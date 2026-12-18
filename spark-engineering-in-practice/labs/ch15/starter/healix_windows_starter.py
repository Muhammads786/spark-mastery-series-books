"""Healix Chapter 15: the latest status of every appointment, and the week to date.

Exercise b1-hx-ch15-ex01 (spec v3), chapter Draft v2 Section 15.4.2 (S1-S11).
Wave 2 session S03 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your Chapter 11 reader
(labs/ch11/healix_reader.py), your Chapter 12 derivations (labs/ch12/derive.py)
and your windows (labs/ch15/windows.py) after the arguments are read:
    python labs/ch15/healix_windows.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or an input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Money is compared
as exact decimal.Decimal values; times are compared as unix_seconds computed in
Spark against the table's UTC times converted in Python with an explicit UTC
zone (collected datetimes are never compared with expected ones). Durations,
job counts and partition counts are never asserted; no speed claim. This
application writes no files.
"""
import os
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch15-windows"
VISITS = os.path.join("data", "healix", "ch11")
HISTORY = os.path.join("data", "healix", "ch15")
INPUTS = {  # mode -> (visits file, status history file)
    "normal": (os.path.join(VISITS, "visit-charges.csv"),
               os.path.join(HISTORY, "appointment-status-history.csv")),
    "empty": (os.path.join(VISITS, "visit-charges-empty.csv"),
              os.path.join(HISTORY, "appointment-status-history-empty.csv")),
    "mutation": (os.path.join(VISITS, "visit-charges.csv"),
                 os.path.join(HISTORY, "appointment-status-history-mutation.csv")),
}
EXPECTED_CURRENT = ("struct<appointment_id:string,status:string,status_changed_at_utc:timestamp,"
                    "source_sequence:bigint>")
EXPECTED_WTD = ("struct<facility_key:string,visit_date:date,visits:bigint,net:decimal(19,2),wtd_visits:bigint,"
                "wtd_net:decimal(29,2),day_rank:int>")
EXPECTED_REJECTED = "struct<appointment_id:string,reason:string>"
D = Decimal


def utc_s(hms, day=6):
    """Seconds since 1970-01-01 00:00 UTC of 2026-04-<day> <hms> UTC (explicit UTC zone)."""
    h, m, s = (int(x) for x in hms.split(":"))
    return int(datetime(2026, 4, day, h, m, s, tzinfo=timezone.utc).timestamp())


# History counts: (missing_status_time, duplicate, kept) per mode.
HISTORY_PARTS = {"normal": (6, 7, 4005), "mutation": (6, 7, 4005), "empty": (0, 0, 0)}
APPOINTMENTS = {"normal": 2000, "mutation": 2000, "empty": 0}
MISSING_IDS = ["A15-0331", "A15-0662", "A15-0993", "A15-1324", "A15-1655", "A15-1986"]
DUPLICATE_IDS = ["A15-0251", "A15-0502", "A15-0753", "A15-1004", "A15-1255", "A15-1506", "A15-1757"]
REJECTED_IDS = ["A15-0401", "A15-0802", "A15-1203", "A15-1604"]
STATUS_NORMAL = {"attended": 799, "booked": 665, "cancelled": 266, "did_not_attend": 266}
STATUS_MUTATION = {"attended": 800, "booked": 665, "cancelled": 266, "did_not_attend": 265}
NAMED = {  # appointment_id -> (status, time on 2026-04-06 UTC, source_sequence)
    "A15-0002": ("did_not_attend", "06:01:00", 3335),
    "A15-0097": ("did_not_attend", "01:36:00", 2065),
    "A15-0194": ("attended", "09:13:00", 3399),
    "A15-0388": ("attended", "06:27:00", 2259),
    "A15-0485": ("attended", "11:04:00", 3496),
    "A15-0679": ("attended", "11:18:00", 2453),
    "A15-0776": ("cancelled", "19:55:00", 3593),
    "A15-0970": ("attended", "16:09:00", 2647),
    "A15-1067": ("did_not_attend", "21:46:00", 3690),
    "A15-1261": ("cancelled", "21:00:00", 2841),
    "A15-1358": ("attended", "23:37:00", 3787),
    "A15-1552": ("did_not_attend", "01:51:00", 3035),
    "A15-1649": ("attended", "08:28:00", 3884),
    "A15-1843": ("attended", "06:42:00", 3229),
    "A15-1940": ("attended", "10:19:00", 3981),
}
MUTATION_CHANGED = ("A15-0002", "attended", "06:01:00", 3335)
WTD = {  # (facility_key, visit_date) -> (visits, net, wtd_visits, wtd_net, day_rank)
    ("HX-BLK", "2026-04-06"): (316, D("37482.50"), 316, D("37482.50"), 6),
    ("HX-BLK", "2026-04-07"): (316, D("37757.50"), 632, D("75240.00"), 4),
    ("HX-BLK", "2026-04-08"): (317, D("37886.25"), 949, D("113126.25"), 1),
    ("HX-BLK", "2026-04-09"): (316, D("37605.00"), 1265, D("150731.25"), 5),
    ("HX-BLK", "2026-04-10"): (315, D("37438.75"), 1580, D("188170.00"), 7),
    ("HX-BLK", "2026-04-11"): (318, D("37848.75"), 1898, D("226018.75"), 2),
    ("HX-BLK", "2026-04-12"): (317, D("37758.75"), 2215, D("263777.50"), 3),
    ("HX-CBD", "2026-04-06"): (945, D("111047.50"), 945, D("111047.50"), 3),
    ("HX-CBD", "2026-04-07"): (946, D("110890.00"), 1891, D("221937.50"), 4),
    ("HX-CBD", "2026-04-08"): (944, D("110772.50"), 2835, D("332710.00"), 5),
    ("HX-CBD", "2026-04-09"): (946, D("111142.50"), 3781, D("443852.50"), 1),
    ("HX-CBD", "2026-04-10"): (945, D("111078.75"), 4726, D("554931.25"), 2),
    ("HX-CBD", "2026-04-11"): (944, D("110730.00"), 5670, D("665661.25"), 7),
    ("HX-CBD", "2026-04-12"): (944, D("110760.00"), 6614, D("776421.25"), 6),
    ("HX-PAR", "2026-04-06"): (316, D("37207.50"), 316, D("37207.50"), 6),
    ("HX-PAR", "2026-04-07"): (317, D("37463.75"), 633, D("74671.25"), 1),
    ("HX-PAR", "2026-04-08"): (316, D("37245.00"), 949, D("111916.25"), 5),
    ("HX-PAR", "2026-04-09"): (316, D("37078.75"), 1265, D("148995.00"), 7),
    ("HX-PAR", "2026-04-10"): (317, D("37426.25"), 1582, D("186421.25"), 2),
    ("HX-PAR", "2026-04-11"): (316, D("37345.00"), 1898, D("223766.25"), 3),
    ("HX-PAR", "2026-04-12"): (317, D("37247.50"), 2215, D("261013.75"), 4),
}
WTD_COLS = ("visits", "net", "wtd_visits", "wtd_net", "day_rank")
# Chapter 13's billable week and per-clinic lines, as fixed numbers (Ch13 Section 13.3).
CH13_WEEK = {"visits": 11044, "net": D("1301212.50")}
CH13_CLINICS = {"HX-BLK": (2215, D("263777.50")), "HX-CBD": (6614, D("776421.25")),
                "HX-PAR": (2215, D("261013.75"))}
LABELS = [
    ("I1", "define-visits", "define the visits read"),
    ("I2", "define-history", "define the status-history read"),
    ("P1", "plan", "cache; split; derive; define quarantine, dedupe, windows, the r7 copy, week to date; schemas"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "count-quarantine", "quarantine.count()"),
    ("A3", "count-history", "history.count()"),
    ("A4", "collect-missing-time", "missing.select('appointment_id').collect()"),
    ("A5", "count-deduped", "deduped.count()"),
    ("A6", "collect-current", "current with changed_s, collected"),
    ("A7", "collect-rejected", "rejected.collect()"),
    ("A8", "count-appointments", "history.select('appointment_id').distinct().count()"),
    ("A9", "collect-current-r7", "current_r7 with changed_s, collected"),
    ("A10", "collect-wtd", "wtd.collect()"),
]
GROUP = {lab: "ch15-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10")
NEEDS = {"B1": ("A1", "A2"), "H1": ("A3",), "H2": ("A4",), "H3": ("A3", "A4", "A5"), "H4": ("A6",),
         "H5": ("A6",), "H6": ("A6",), "H7": ("A7",), "H8": ("A6", "A7", "A8"), "D1": ("A6", "A9"),
         "W1": ("A10",), "W2": ("A10",), "W3": ("A10",), "W4": ("A10",), "R1": ("A10",),
         "R2": ("A3", "A4", "A5"), "R3": ("A1", "A2"),
         "E1": ("A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10"), "M1": ("A6",)}
CHECK_ORDER = ["V0", "B1", "S1", "S2", "S3", "H1", "H2", "H3", "H4", "H5", "H6", "H7", "H8", "D1",
               "W1", "W2", "W3", "W4", "R1", "R2", "R3", "E1", "M1", "X1", "X3"]
USAGE = "usage: healix_windows.py [--empty | --mutation] [--pause]"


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


def dsum(values):
    """Exact Decimal sum; None (Spark's null) when there is nothing to add or any value is null."""
    values = list(values)
    if not values or any(v is None for v in values):
        return None
    return sum((v if isinstance(v, Decimal) else Decimal(repr(v)) for v in values), Decimal("0"))


def status_counts(current):
    counts = {}
    for r in current:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    return counts


def status_order(*dicts):
    return sorted(set().union(*dicts), key=lambda s: (s is None, str(s)))


def judge_counts(counts, expected):
    for s in status_order(counts, expected):
        if counts.get(s, 0) != expected.get(s, 0):
            return "%s=%d expected %d" % (s, counts.get(s, 0), expected.get(s, 0))
    return None


def judge_named(by_id, aid, want):
    """None when appointment aid is in A6 exactly as want=(status, hms, sequence); else the reason."""
    rows = by_id.get(aid, [])
    if not rows:
        return "%s missing" % aid
    if len(rows) != 1:
        return "%s rows=%d" % (aid, len(rows))
    r = rows[0]
    status, hms, seq = want
    for col, got, exp in (("status", r["status"], status), ("changed_s", r["changed_s"], utc_s(hms)),
                          ("source_sequence", r["source_sequence"], seq)):
        if got != exp:
            return "%s %s=%s expected %s" % (aid, col, got, exp)
    return None


def row_tuple(r):
    return (str(r["appointment_id"]), str(r["status"]), r["changed_s"], r["source_sequence"])


def judge_d1(first, r7):
    a = sorted(row_tuple(r) for r in first)
    b = sorted(row_tuple(r) for r in r7)
    if len(a) != len(b):
        return "FAIL", "rows r7=%d first=%d" % (len(b), len(a))
    cols = ("appointment_id", "status", "changed_s", "source_sequence")
    for x, y in zip(a, b):
        for i, col in enumerate(cols):
            if x[i] != y[i]:
                return "FAIL", "%s %s r7=%s first=%s" % (x[0], col, y[i], x[i])
    return "PASS", "repartition(7) copy equals the first result, %d rows row for row" % len(a)


def wtd_key(r):
    return (str(r["facility_key"]), str(r["visit_date"]))


def judge_w(cid, wtd_rows):
    if cid == "W1":
        if len(wtd_rows) != len(WTD):
            return "FAIL", "keys=%d expected %d" % (len(wtd_rows), len(WTD))
        seen = set()
        for r in sorted(wtd_rows, key=wtd_key):
            k = wtd_key(r)
            if k not in WTD:
                return "FAIL", "unexpected key %s %s" % k
            if k in seen:
                return "FAIL", "duplicate key %s %s" % k
            seen.add(k)
        return "PASS", "21 keys (3 clinics x 7 dates), each once"
    by_key = {wtd_key(r): r for r in wtd_rows}
    cols = {"W2": ("visits", "net"), "W3": ("wtd_visits", "wtd_net"), "W4": ("day_rank",)}[cid]
    for k in sorted(WTD):
        r = by_key.get(k)
        if r is None:
            return "FAIL", "%s %s missing" % k
        for col in cols:
            want = WTD[k][WTD_COLS.index(col)]
            if r[col] != want:
                return "FAIL", "%s %s %s=%s expected %s" % (k[0], k[1], col, r[col], want)
    if cid == "W4":
        for clinic in sorted({k[0] for k in WTD}):
            ranks = sorted(r["day_rank"] for r in wtd_rows if str(r["facility_key"]) == clinic)
            if ranks != list(range(1, 8)):
                return "FAIL", "%s ranks=%s expected 1-7" % (clinic, ranks)
        return "PASS", "21 day ranks equal the table; each clinic's ranks are 1-7"
    return "PASS", "21 rows' %s equal the table" % " and ".join(cols)


def last_per_clinic(wtd_rows):
    last = {}
    for r in sorted(wtd_rows, key=wtd_key):
        last[str(r["facility_key"])] = r
    return last


def judge_r1(wtd_rows, mode):
    if mode == "empty":
        return ("FAIL", "empty: rows=%d" % len(wtd_rows)) if wtd_rows else ("PASS", "no rows")
    visits = sum(r["visits"] for r in wtd_rows)
    if visits != CH13_WEEK["visits"]:
        return "FAIL", "visits=%d expected %d" % (visits, CH13_WEEK["visits"])
    net = dsum(r["net"] for r in wtd_rows)
    if net != CH13_WEEK["net"]:
        return "FAIL", "net=%s expected %s" % (net, CH13_WEEK["net"])
    last = last_per_clinic(wtd_rows)
    for code in sorted(CH13_CLINICS):
        want_v, want_n = CH13_CLINICS[code]
        r = last.get(code)
        if r is None:
            return "FAIL", "%s missing" % code
        if r["wtd_visits"] != want_v:
            return "FAIL", "%s last wtd_visits=%s chapter13=%d" % (code, r["wtd_visits"], want_v)
        if r["wtd_net"] != want_n:
            return "FAIL", "%s last wtd_net=%s chapter13=%s" % (code, r["wtd_net"], want_n)
    return "PASS", "visits 11044, net 1301212.50; each clinic's last running total = its Chapter 13 line"


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): the Chapter 11 reader, Chapter 12 derive, this chapter's windows ---
    for rel in ("labs/ch15", "labs/ch12", "labs/ch11"):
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
        from windows_colleague import (STATUS_SCHEMA, dedupe, latest_status, read_status_history, split_missing_time,
                             week_to_date)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: windows_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 input counts without Spark (both files) -----------------------------------
    path, history_path = INPUTS[mode]
    try:
        n_input = count_records(path)
        n_history = count_records(history_path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("input records (counted without Spark): visits=%d history=%d" % (n_input, n_history))
    print("history schema (windows.STATUS_SCHEMA): %s" % STATUS_SCHEMA)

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
        print("inputs: visits=%s history=%s" % (path, history_path))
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

        a1 = a2 = a3 = a5 = a8 = None
        a4 = a6 = a7 = a9 = a10 = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1, I2 define the reads -------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_visits(spark, path)
            sc.setJobGroup(GROUP["I2"], DESC["I2"])
            ran.add("I2")
            history = read_status_history(spark, history_path)

            # S6 P1 cache, split, derive, quarantine, dedupe, windows, r7 copy, wtd, schemas (no action) ----
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            p1_error = None
            try:
                parsed.cache()
                history.cache()
                clean, quarantine = split_visits(parsed)
                derived = derive_columns(clean)
                timed, missing = split_missing_time(history)
                deduped = dedupe(timed)
                current, rejected = latest_status(deduped)
                current_r7, _ = latest_status(dedupe(split_missing_time(history.repartition(7))[0]))
                wtd = week_to_date(derived)
                current_schema = current.schema.simpleString()
                wtd_schema = wtd.schema.simpleString()
                rejected_schema = rejected.schema.simpleString()
            except Exception as exc:
                p1_error = exc
            if p1_error is not None:
                print("P1 FAILED: %s" % p1_error.__class__.__name__)
                found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(p1_error))
                print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                for cid in ("S1", "S2", "S3"):
                    checks.put(cid, "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                stopped = "stopped in P1"
            else:
                for cid, got, want in (("S1", current_schema, EXPECTED_CURRENT), ("S2", wtd_schema, EXPECTED_WTD),
                                       ("S3", rejected_schema, EXPECTED_REJECTED)):
                    checks.put(cid, *(("PASS", "") if got == want else ("FAIL", "schema %s" % got)))

                with_s = F.unix_seconds("status_changed_at_utc")
                # S7 A1, A2 ----------------------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                if ok:
                    ok, a2 = act("A2", lambda: quarantine.count())
                # S8 A3-A5 ---------------------------------------------------------------
                if ok:
                    ok, a3 = act("A3", lambda: history.count())
                if ok:
                    ok, rows = act("A4", lambda: missing.select("appointment_id").collect())
                    if ok:
                        a4 = [r["appointment_id"] for r in rows]
                if ok:
                    ok, a5 = act("A5", lambda: deduped.count())
                if ok:
                    print("HISTORY %d = %d missing_status_time + %d duplicate + %d kept"
                          % (a3, len(a4), a3 - len(a4) - a5, a5))
                # S9 A6-A9 ---------------------------------------------------------------
                if ok:
                    ok, rows = act("A6", lambda: current.withColumn("changed_s", with_s).collect())
                    if ok:
                        a6 = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A7", lambda: rejected.collect())
                    if ok:
                        a7 = [r.asDict() for r in rows]
                if ok:
                    ok, a8 = act("A8", lambda: history.select("appointment_id").distinct().count())
                if ok:
                    ok, rows = act("A9", lambda: current_r7.withColumn("changed_s", with_s).collect())
                    if ok:
                        a9 = [r.asDict() for r in rows]
                # S10 A10 (normal and empty only) -----------------------------------------
                if ok and mode in ("normal", "empty"):
                    ok, rows = act("A10", lambda: wtd.collect())
                    if ok:
                        a10 = [r.asDict() for r in rows]
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if a6 is not None and a7 is not None and a8 is not None:
            print("APPOINTMENTS %d = %d current + %d rejected" % (a8, len(a6), len(a7)))
            counts = status_counts(a6)
            print("STATUS " + (" ".join("%s=%d" % (s, counts[s]) for s in status_order(counts)) or "(none)"))
            for r in sorted(a7, key=lambda r: str(r["appointment_id"])):
                print("REJECTED %s %s" % (r["appointment_id"], r["reason"]))
        changed = []
        if mode == "mutation" and a6 is not None:
            by_id = {}
            for r in a6:
                by_id.setdefault(r["appointment_id"], []).append(r)
            for aid in sorted(NAMED):
                rows = by_id.get(aid, [])
                if len(rows) == 1 and rows[0]["status"] != NAMED[aid][0]:
                    changed.append(aid)
                    print("CHANGED %s %s -> %s" % (aid, NAMED[aid][0], rows[0]["status"]))
        if a10 is not None:
            print("WEEK TO DATE (%d rows, billable visits)" % len(a10))
            for r in sorted(a10, key=wtd_key):
                print("  %s  %s%6d%11s%6d%11s%3d" % (r["facility_key"], r["visit_date"], r["visits"], r["net"],
                                                    r["wtd_visits"], r["wtd_net"], r["day_rank"]))
            last = last_per_clinic(a10)
            print("LAST " + (" | ".join("%s %d %s" % (k, r["wtd_visits"], r["wtd_net"])
                                        for k, r in sorted(last.items())) or "(no rows)"))
        if mode in ("normal", "empty") and a1 is not None and a2 is not None:
            print("RECONCILIATION %d = %d + %d" % (n_input, a1 - a2, a2))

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
            clean_n = a1 - a2
            if a1 != n_input:
                checks.put("B1", "FAIL", "read=%d input=%d" % (a1, n_input))
            elif n_input != clean_n + a2:
                checks.put("B1", "FAIL", "%d != %d + %d" % (n_input, clean_n, a2))
            else:
                checks.put("B1", "PASS", "%d = %d + %d" % (n_input, clean_n, a2))
        miss_e, dup_e, kept_e = HISTORY_PARTS[mode]
        if gate("H1"):
            checks.put("H1", *(("PASS", "rows %d = file %d" % (a3, n_history)) if a3 == n_history else
                               ("FAIL", "rows=%d file=%d" % (a3, n_history))))
        if gate("H2"):
            want = MISSING_IDS if mode != "empty" else []
            got = sorted(str(x) for x in a4)
            checks.put("H2", *(("PASS", "missing=%d (%s)" % (len(got), ", ".join(got) or "none")) if got == want else
                               ("FAIL", "missing=%s expected %s" % (",".join(got) or "none",
                                                                   ",".join(want) or "none"))))
        if gate("H3"):
            dups = a3 - len(a4) - a5
            checks.put("H3", *(("PASS", "duplicates=%d" % dups) if dups == dup_e else
                               ("FAIL", "duplicates=%d expected %d" % (dups, dup_e))))
        by_id = {}
        for r in a6 or []:
            by_id.setdefault(str(r["appointment_id"]), []).append(r)
        if gate("H4"):
            repeated = sorted(aid for aid, rs in by_id.items() if len(rs) > 1)
            checks.put("H4", *(("FAIL", "%s rows=%d" % (repeated[0], len(by_id[repeated[0]]))) if repeated else
                               ("PASS", "%d rows, one per appointment" % len(a6))))
        for cid in ("H5", "H6"):
            if mode != "normal":
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
            elif gate(cid):
                if cid == "H5":
                    why = judge_counts(status_counts(a6), STATUS_NORMAL)
                    checks.put("H5", *(("FAIL", why) if why else
                                       ("PASS", "attended 799, booked 665, cancelled 266, did_not_attend 266")))
                else:
                    why = next((w for w in (judge_named(by_id, aid, NAMED[aid]) for aid in sorted(NAMED)) if w), None)
                    checks.put("H6", *(("FAIL", why) if why else
                                       ("PASS", "15 named rows as the table (status, changed_s, sequence)")))
        if gate("H7"):
            want = REJECTED_IDS if mode != "empty" else []
            got = sorted(str(r["appointment_id"]) for r in a7)
            if len(got) != len(want):
                checks.put("H7", "FAIL", "rejected=%d expected %d" % (len(got), len(want)))
            elif got != want:
                checks.put("H7", "FAIL", "unexpected %s" % next(g for g in got if g not in want))
            elif any(r["reason"] != "unresolvable_tie" for r in a7):
                bad = sorted((str(r["appointment_id"]), str(r["reason"])) for r in a7
                             if r["reason"] != "unresolvable_tie")[0]
                checks.put("H7", "FAIL", "%s reason=%s expected unresolvable_tie" % bad)
            else:
                checks.put("H7", "PASS", "rejected=%d unresolvable_tie (%s)" % (len(got), ", ".join(got) or "none"))
        if gate("H8"):
            both = sorted(set(by_id) & {str(r["appointment_id"]) for r in a7})
            if a8 != len(a6) + len(a7):
                checks.put("H8", "FAIL", "%d != %d + %d" % (a8, len(a6), len(a7)))
            elif both:
                checks.put("H8", "FAIL", "%s both current and rejected" % both[0])
            else:
                checks.put("H8", "PASS", "%d = %d + %d" % (a8, len(a6), len(a7)))
        if gate("D1"):
            checks.put("D1", *judge_d1(a6, a9))
        for cid in ("W1", "W2", "W3", "W4"):
            if mode != "normal":
                checks.put(cid, "SKIPPED", "%s mode%s" % (mode, ": E1 instead" if mode == "empty" else ""))
            elif gate(cid):
                checks.put(cid, *judge_w(cid, a10))
        if mode == "mutation":
            checks.put("R1", "SKIPPED", "mutation mode")
        elif gate("R1"):
            checks.put("R1", *judge_r1(a10, mode))
        if gate("R2"):
            parts = (len(a4), a3 - len(a4) - a5, a5)
            if a3 == sum(parts) and parts == (miss_e, dup_e, kept_e):
                checks.put("R2", "PASS", "%d = %d + %d + %d" % ((a3,) + parts))
            else:
                checks.put("R2", "FAIL", "%d = %d + %d + %d expected %d + %d + %d"
                           % ((a3,) + parts + (miss_e, dup_e, kept_e)))
        if mode == "mutation":
            checks.put("R3", "SKIPPED", "mutation mode")
        elif gate("R3"):
            checks.put("R3", *(("PASS", "%d = %d + %d" % (n_input, a1 - a2, a2)) if n_input == (a1 - a2) + a2 else
                               ("FAIL", "%d != %d + %d" % (n_input, a1 - a2, a2))))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            nonzero = [("A%d" % i, v) for i, v in ((3, a3), (5, a5), (8, a8)) if v != 0]
            rows_left = [("A%d" % i, len(v)) for i, v in ((4, a4), (6, a6), (7, a7), (9, a9), (10, a10)) if v]
            if nonzero:
                checks.put("E1", "FAIL", ", ".join("%s=%d" % kv for kv in nonzero))
            elif rows_left:
                checks.put("E1", "FAIL", ", ".join("%s rows=%d" % kv for kv in rows_left))
            else:
                checks.put("E1", "PASS", "A3, A5, A8 are 0; A4, A6, A7, A9, A10 have no rows")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            why = judge_counts(status_counts(a6), STATUS_MUTATION)
            if why is None:
                aid, status, hms, seq = MUTATION_CHANGED
                why = judge_named(by_id, aid, (status, hms, seq))
            if why is None:
                why = next((w for w in (judge_named(by_id, aid, NAMED[aid]) for aid in sorted(NAMED)
                                        if aid != MUTATION_CHANGED[0]) if w), None)
            if why is None and changed != [MUTATION_CHANGED[0]]:
                why = "changed=%s expected %s" % (",".join(changed) or "none", MUTATION_CHANGED[0])
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "attended 800, did_not_attend 265; A15-0002 attended 06:01:00 3335; "
                                        "the other 14 named rows unchanged; one CHANGED line")))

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
            base = ["V0", "B1", "H1", "H2", "H3", "H4"]
            if mode == "normal":
                business = base + ["H5", "H6", "H7", "H8", "D1", "W1", "W2", "W3", "W4"]
            else:
                business = base + ["H7", "H8", "D1", "E1"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("S1", "S2", "S3")):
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
