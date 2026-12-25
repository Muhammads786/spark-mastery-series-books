"""Healix Chapter 16: every session on the right local day, in the right place.

Exercise b1-hx-ch16-ex01 (spec v2), chapter Draft v2 Section 16.4.2 (S1-S11).
Wave 2 session S03 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module
labs/ch16/sessions.py and the Chapter 11 count_records after the arguments are read:
    python labs/ch16/healix_sessions.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or the input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Instants are
compared as unix_seconds computed in Spark against the table's UTC times
converted in Python with an explicit UTC zone; dates as date values; minutes as
integers. Nothing is compared as a formatted string and no collected datetime is
compared with an expected one. Durations, job counts and partition counts are
never asserted; no speed claim. This application writes no files.
"""
import os
import re
import sys
from datetime import date, datetime, timezone

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch16-sessions"
DATA = os.path.join("data", "healix", "ch16")
FACILITIES = os.path.join(DATA, "facilities.csv")
INPUTS = {  # mode -> (sessions file, lookup)
    "normal": (os.path.join(DATA, "sessions.csv"), FACILITIES),
    "empty": (os.path.join(DATA, "sessions-empty.csv"), FACILITIES),
    "mutation": (os.path.join(DATA, "sessions-mutation.csv"), FACILITIES),
}
EXPECTED_SESSIONS = ("struct<session_id:string,report_key:string,channel:string,started_utc:timestamp,"
                     "ended_utc:timestamp,local_date:date,utc_offset_min:bigint,duration_min:bigint>")
EXPECTED_DAILY = "struct<report_key:string,local_date:date,sessions:bigint,ended:bigint,open:bigint,minutes:bigint>"
EXPECTED_QUARANTINE = "struct<session_id:string,reason:string>"


def utc_s(text):
    """Seconds since 1970-01-01 00:00 UTC of 'YYYY-MM-DD HH:MM' read as UTC (explicit UTC zone)."""
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp())


QUARANTINE = {"S16-9002": "bad_time", "S16-9003": "bad_time", "S16-9004": "bad_time",
              "S16-9005": "ends_before_start", "S16-9006": "ends_before_start",
              "S16-9007": "unknown_facility", "S16-9008": "unknown_facility",
              "S16-9009": "missing_start", "S16-9010": "missing_start"}
TELEHEALTH = {"normal": 561, "mutation": 561, "empty": 0}
OPEN = {"normal": 68, "mutation": 68, "empty": 0}
TOTAL_MINUTES = 94338
NAMED = {  # session_id -> (report_key, started_utc, local_date, utc_offset_min, duration_min or None)
    "S16-0001": ("HX-BNE", "2026-03-31 21:37", "2026-04-01", 600, 17),
    "S16-0002": ("HX-CBD", "2026-04-01 21:14", "2026-04-02", 660, 24),
    "S16-0005": ("TELEHEALTH", "2026-04-04 18:25", "2026-04-05", 600, 45),
    "S16-0006": ("HX-CBD", "2026-04-06 00:42", "2026-04-06", 600, 52),
    "S16-0041": ("HX-BNE", "2026-04-06 05:17", "2026-04-06", 600, None),
    "S16-0109": ("HX-BNE", "2026-04-04 13:13", "2026-04-04", 600, 23),
    "S16-0578": ("HX-CBD", "2026-04-04 12:26", "2026-04-04", 660, 56),
    "S16-0600": ("TELEHEALTH", "2026-04-04 16:00", "2026-04-05", 600, 10),
    "S16-0845": ("TELEHEALTH", "2026-04-04 15:25", "2026-04-05", 660, 25),
    "S16-1090": ("TELEHEALTH", "2026-04-04 16:50", "2026-04-05", 600, 40),
    "S16-2665": ("TELEHEALTH", "2026-04-04 15:05", "2026-04-05", 660, None),
    "S16-9001": ("TELEHEALTH", "2026-04-04 14:30", "2026-04-05", 660, 120),
}
NAMED_COLS = ("report_key", "started_s", "local_date", "utc_offset_min", "duration_min")
REPEATED = ["S16-0600", "S16-0845", "S16-1090", "S16-2665"]
CHANGE_S = 1775318400  # 2026-04-04 16:00 UTC: Sydney's daylight saving ends
SYDNEY = "Australia/Sydney"
ACROSS = ("S16-9001", 120, "2026-04-05")  # T3: elapsed minutes and local date
DAILY = {  # (report_key, local_date) -> (sessions, ended, open, minutes)
    ("HX-BLK", "2026-04-01"): (80, 79, 1, 2764),
    ("HX-BLK", "2026-04-02"): (80, 78, 2, 2720),
    ("HX-BLK", "2026-04-03"): (80, 78, 2, 2698),
    ("HX-BLK", "2026-04-04"): (80, 78, 2, 2718),
    ("HX-BLK", "2026-04-05"): (80, 78, 2, 2710),
    ("HX-BLK", "2026-04-06"): (80, 77, 3, 2674),
    ("HX-BLK", "2026-04-07"): (80, 78, 2, 2722),
    ("HX-BNE", "2026-04-01"): (80, 78, 2, 2732),
    ("HX-BNE", "2026-04-02"): (80, 78, 2, 2752),
    ("HX-BNE", "2026-04-03"): (80, 79, 1, 2779),
    ("HX-BNE", "2026-04-04"): (80, 79, 1, 2761),
    ("HX-BNE", "2026-04-05"): (80, 78, 2, 2728),
    ("HX-BNE", "2026-04-06"): (80, 77, 3, 2701),
    ("HX-BNE", "2026-04-07"): (80, 78, 2, 2740),
    ("HX-CBD", "2026-04-01"): (80, 77, 3, 2696),
    ("HX-CBD", "2026-04-02"): (80, 78, 2, 2720),
    ("HX-CBD", "2026-04-03"): (80, 78, 2, 2762),
    ("HX-CBD", "2026-04-04"): (80, 78, 2, 2732),
    ("HX-CBD", "2026-04-05"): (80, 78, 2, 2710),
    ("HX-CBD", "2026-04-06"): (80, 79, 1, 2776),
    ("HX-CBD", "2026-04-07"): (80, 78, 2, 2758),
    ("HX-PAR", "2026-04-01"): (80, 79, 1, 2741),
    ("HX-PAR", "2026-04-02"): (80, 78, 2, 2738),
    ("HX-PAR", "2026-04-03"): (80, 77, 3, 2691),
    ("HX-PAR", "2026-04-04"): (80, 77, 3, 2679),
    ("HX-PAR", "2026-04-05"): (80, 78, 2, 2742),
    ("HX-PAR", "2026-04-06"): (80, 79, 1, 2749),
    ("HX-PAR", "2026-04-07"): (80, 78, 2, 2740),
    ("TELEHEALTH", "2026-04-01"): (80, 78, 2, 2505),
    ("TELEHEALTH", "2026-04-02"): (80, 78, 2, 2515),
    ("TELEHEALTH", "2026-04-03"): (80, 78, 2, 2535),
    ("TELEHEALTH", "2026-04-04"): (80, 78, 2, 2545),
    ("TELEHEALTH", "2026-04-05"): (81, 79, 2, 2685),
    ("TELEHEALTH", "2026-04-06"): (80, 78, 2, 2575),
    ("TELEHEALTH", "2026-04-07"): (80, 79, 1, 2545),
}
DAILY_COLS = ("sessions", "ended", "open", "minutes")
MUTATION_DAILY = {("HX-CBD", "2026-04-04"): (79, 77, 2, 2676), ("HX-CBD", "2026-04-05"): (81, 79, 2, 2766)}
MUTATION_MOVED = ("S16-0578", "2026-04-05", 660, 56)
LABELS = [
    ("I1", "define-sessions", "define the sessions read"),
    ("I2", "define-lookup", "define the lookup read"),
    ("P1", "plan", "cache; parse; quarantine; local times; daily; schemas"),
    ("A1", "count-raw", "raw.count()"),
    ("A2", "collect-quarantine", "quarantine.collect()"),
    ("A3", "count-sessions", "sessions.count()"),
    ("A4", "null-counts", "count(*), count(report_key = TELEHEALTH), count(ended_utc), count(duration_min)"),
    ("A5", "collect-named", "the named rows with started_s, collected"),
    ("A6", "collect-repeated-hour", "the repeated hour with started_s, collected"),
    ("A7", "collect-daily", "per_day.collect()"),
]
GROUP = {lab: "ch16-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7")
NEEDS = {"B1": ("A1",), "Q1": ("A2",), "N1": ("A4",), "N2": ("A4",), "T1": ("A5",), "T2": ("A6",), "T3": ("A5",),
         "W1": ("A7",), "W2": ("A7",), "R1": ("A1", "A2", "A3"), "R2": ("A3", "A4", "A7"),
         "E1": ("A1", "A2", "A3", "A5", "A6", "A7"), "M1": ("A5", "A7")}
CHECK_ORDER = ["V0", "B1", "S1", "S2", "S3", "Q1", "N1", "N2", "T1", "T2", "T3", "W1", "W2", "R1", "R2", "E1", "M1",
               "X1", "X3"]
USAGE = "usage: healix_sessions.py [--empty | --mutation] [--pause]"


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


def show(v):
    return "null" if v is None else str(v)


def iso_utc(seconds):
    """Display only: the UTC instant of seconds since the epoch, written ...Z."""
    return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def local_hm(seconds, offset_min):
    """Display only: the local wall clock (HH:MM) of an instant at the row's own offset."""
    return datetime.fromtimestamp(seconds + offset_min * 60, tz=timezone.utc).strftime("%H:%M")


def expected_named(sid):
    rk, utc, ld, off, dur = NAMED[sid]
    return {"report_key": rk, "started_s": utc_s(utc), "local_date": date.fromisoformat(ld), "utc_offset_min": off,
            "duration_min": dur}


def judge_named(by_id, sid, want):
    rows = by_id.get(sid, [])
    if not rows:
        return "%s missing" % sid
    if len(rows) != 1:
        return "%s rows=%d" % (sid, len(rows))
    for col in NAMED_COLS:
        if rows[0][col] != want[col]:
            return "%s %s=%s expected %s" % (sid, col, show(rows[0][col]), show(want[col]))
    return None


def judge_table(rows, expected):
    """First difference of a collected daily table from an expected one, in key order; None when equal."""
    by_key = {}
    for r in rows:
        by_key[(str(r["report_key"]), str(r["local_date"]))] = r
    for k in sorted(expected):
        r = by_key.get(k)
        if r is None:
            return "%s %s missing" % k
        for col in DAILY_COLS:
            want = expected[k][DAILY_COLS.index(col)]
            if r[col] != want:
                return "%s %s %s=%s expected %s" % (k[0], k[1], col, show(r[col]), want)
    extra = sorted(k for k in by_key if k not in expected)
    if extra:
        return "unexpected key %s %s" % extra[0]
    return None


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): the Chapter 11 count_records and this chapter's module ---------
    for rel in ("labs/ch16", "labs/ch11"):
        where = os.path.abspath(rel)
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from healix_reader import count_records
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: healix_reader %s\n" % exc.__class__.__name__)
        return 1
    try:
        from sessions_colleague import (FACILITY_SCHEMA, SESSION_SCHEMA, daily, local_times, parse_times, read_facilities,
                              read_sessions, split_quarantine)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: sessions_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 input count without Spark (the sessions file) ----------------------------
    path, facilities_path = INPUTS[mode]
    try:
        n_input = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("input records (counted without Spark): %d" % n_input)
    print("schemas (sessions.py): sessions=%s | facilities=%s" % (SESSION_SCHEMA, FACILITY_SCHEMA))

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
        print("inputs: sessions=%s facilities=%s" % (path, facilities_path))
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

        a1 = a3 = a4 = None
        a2 = a5 = a6 = a7 = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1, I2 define the reads -------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            raw = read_sessions(spark, path)
            sc.setJobGroup(GROUP["I2"], DESC["I2"])
            ran.add("I2")
            facilities = read_facilities(spark, facilities_path)

            # S6 P1 cache, parse, quarantine, local times, daily, schemas (no action) -------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            p1_error = None
            try:
                raw.cache()
                parsed = parse_times(raw)
                kept, quarantine = split_quarantine(parsed, facilities)
                sessions = local_times(kept)
                sessions.cache()
                per_day = daily(sessions)
                sessions_schema = sessions.schema.simpleString()
                daily_schema = per_day.schema.simpleString()
                quarantine_schema = quarantine.schema.simpleString()
                # A5 / A6 definitions (no action). The local start is started_utc plus the row's own
                # utc_offset_min; the zone is the lookup's for the report key (telehealth: Sydney).
                started_s = F.unix_seconds("started_utc")
                zones = facilities.select(F.col("facility_code").alias("report_key"), "timezone")
                named_df = sessions.filter(F.col("session_id").isin(list(NAMED))).withColumn("started_s", started_s)
                local_hour = F.date_format(F.timestamp_seconds(F.unix_seconds("started_utc")
                                                               + F.col("utc_offset_min") * 60), "yyyy-MM-dd HH")
                repeated_df = (sessions.join(zones, on="report_key", how="left")
                               .filter((local_hour == "2026-04-05 02")
                                       & (F.coalesce(F.col("timezone"), F.lit(SYDNEY)) == SYDNEY))
                               .drop("timezone")
                               .withColumn("started_s", started_s))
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
                for cid, got, want in (("S1", sessions_schema, EXPECTED_SESSIONS), ("S2", daily_schema, EXPECTED_DAILY),
                                       ("S3", quarantine_schema, EXPECTED_QUARANTINE)):
                    checks.put(cid, *(("PASS", "") if got == want else ("FAIL", "schema %s" % got)))

                # S7 A1, A2; S8 A3, A4 -----------------------------------------------
                ok, a1 = act("A1", lambda: raw.count())
                if ok:
                    ok, rows = act("A2", lambda: quarantine.collect())
                    if ok:
                        a2 = [r.asDict() for r in rows]
                if ok:
                    ok, a3 = act("A3", lambda: sessions.count())
                if ok:
                    ok, rows = act("A4", lambda: sessions.agg(
                        F.count("*"), F.count(F.when(F.col("report_key") == "TELEHEALTH", 1)),
                        F.count("ended_utc"), F.count("duration_min")).collect())
                    if ok:
                        a4 = tuple(rows[0])
                # S9 A5, A6; S10 A7 --------------------------------------------------
                if ok:
                    ok, rows = act("A5", lambda: named_df.collect())
                    if ok:
                        a5 = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A6", lambda: repeated_df.collect())
                    if ok:
                        a6 = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A7", lambda: per_day.collect())
                    if ok:
                        a7 = [r.asDict() for r in rows]
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if a1 is not None and a2 is not None and a3 is not None:
            print("ROWS %d = %d kept + %d quarantined" % (a1, a3, len(a2)))
        if a2 is not None:
            for r in sorted(a2, key=lambda r: str(r["session_id"])):
                print("QUARANTINED %s %s" % (r["session_id"], r["reason"]))
        if a4 is not None:
            print("NULLS facility_code=%d (telehealth) ended_utc=%d (open) duration_min=%d"
                  % (a4[1], a4[0] - a4[2], a4[0] - a4[3]))

        def row_line(r):
            return "%s %s %s %s %s %+d %s" % (r["session_id"], r["report_key"], iso_utc(r["started_s"]),
                                              local_hm(r["started_s"], r["utc_offset_min"]), r["local_date"],
                                              r["utc_offset_min"], show(r["duration_min"]))
        if a5 is not None:
            for r in sorted(a5, key=lambda r: (r["started_s"], str(r["session_id"]))):
                print("NAMED " + row_line(r))
        if a6 is not None:
            for r in sorted(a6, key=lambda r: (r["started_s"], str(r["session_id"]))):
                print("REPEATED HOUR %s %s %s %+d" % (r["session_id"], iso_utc(r["started_s"]),
                                                      local_hm(r["started_s"], r["utc_offset_min"]),
                                                      r["utc_offset_min"]))
        named_by_id = {}
        for r in a5 or []:
            named_by_id.setdefault(str(r["session_id"]), []).append(r)
        moved = []
        if mode == "mutation" and a5 is not None:
            for sid in sorted(NAMED):
                rows = named_by_id.get(sid, [])
                normal_date = date.fromisoformat(NAMED[sid][2])
                if len(rows) == 1 and rows[0]["local_date"] != normal_date:
                    moved.append(sid)
                    print("MOVED %s %s -> %s" % (sid, normal_date, rows[0]["local_date"]))
        if a7 is not None:
            print("SESSIONS PER LOCAL DAY (%d rows)" % len(a7))
            for r in sorted(a7, key=lambda r: (str(r["report_key"]), str(r["local_date"]))):
                print("  %-10s  %s  %d  %d  %d  %s" % (r["report_key"], r["local_date"], r["sessions"], r["ended"],
                                                     r["open"], show(r["minutes"])))
            print("TOTAL sessions=%d ended=%d open=%d minutes=%s" % (
                sum(r["sessions"] for r in a7), sum(r["ended"] for r in a7), sum(r["open"] for r in a7),
                show(sum(r["minutes"] for r in a7 if r["minutes"] is not None))))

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
            got = {str(r["session_id"]): r["reason"] for r in a2}
            why = None
            for sid in sorted(set(want) | set(got)):
                if sid in got and sid in want and got[sid] != want[sid]:
                    why = "%s reason=%s expected %s" % (sid, got[sid], want[sid])
                elif sid not in want:
                    why = "unexpected %s" % sid
                elif sid not in got:
                    why = "missing %s" % sid
                if why:
                    break
            if why is None and len(a2) != len(got):
                why = "duplicate quarantine rows: %d rows for %d ids" % (len(a2), len(got))
            checks.put("Q1", *(("FAIL", why) if why else
                               ("PASS", "%d quarantined, each with its reason" % len(got))))
        if gate("N1"):
            want = TELEHEALTH[mode]
            checks.put("N1", *(("PASS", "telehealth=%d" % a4[1]) if a4[1] == want else
                               ("FAIL", "telehealth=%d expected %d" % (a4[1], want))))
        if gate("N2"):
            want, open_n = OPEN[mode], a4[0] - a4[2]
            if open_n != want:
                checks.put("N2", "FAIL", "open=%d expected %d" % (open_n, want))
            elif a4[2] != a4[3]:
                checks.put("N2", "FAIL", "ended=%d durations=%d" % (a4[2], a4[3]))
            else:
                checks.put("N2", "PASS", "open=%d; ended %d = durations %d" % (open_n, a4[2], a4[3]))
        if mode != "normal":
            checks.put("T1", "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
        elif gate("T1"):
            why = next((w for w in (judge_named(named_by_id, sid, expected_named(sid)) for sid in sorted(NAMED)) if w),
                       None)
            checks.put("T1", *(("FAIL", why) if why else
                               ("PASS", "12 named rows as the table (report_key, started_s, local_date, "
                                        "utc_offset_min, duration_min)")))
        for cid in ("T2", "T3"):
            if mode == "empty":
                checks.put(cid, "SKIPPED", "empty mode: E1 instead")
            elif not gate(cid):
                continue
            elif cid == "T2":
                ids = sorted(str(r["session_id"]) for r in a6)
                why = None
                if ids != REPEATED:
                    why = "repeated=%s" % (",".join(ids) or "none")
                else:
                    for r in sorted(a6, key=lambda r: str(r["session_id"])):
                        want = 660 if r["started_s"] < CHANGE_S else 600
                        if r["utc_offset_min"] != want:
                            why = "%s utc_offset_min=%s expected %d" % (r["session_id"], show(r["utc_offset_min"]),
                                                                         want)
                            break
                checks.put("T2", *(("FAIL", why) if why else
                                   ("PASS", "S16-0600, S16-0845, S16-1090, S16-2665; 660 before 16:00 UTC, 600 after")))
            else:
                sid, dur, ld = ACROSS
                rows = named_by_id.get(sid, [])
                if not rows:
                    why = "%s missing" % sid
                elif rows[0]["duration_min"] != dur:
                    why = "%s duration_min=%s expected %d" % (sid, show(rows[0]["duration_min"]), dur)
                elif rows[0]["local_date"] != date.fromisoformat(ld):
                    why = "%s local_date=%s expected %s" % (sid, rows[0]["local_date"], ld)
                else:
                    why = None
                checks.put("T3", *(("FAIL", why) if why else ("PASS", "S16-9001 120 elapsed minutes, 2026-04-05")))
        for cid in ("W1", "W2"):
            if mode != "normal":
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
            elif gate(cid):
                if cid == "W1":
                    keys = [(str(r["report_key"]), str(r["local_date"])) for r in a7]
                    dup = sorted(k for k in set(keys) if keys.count(k) > 1)
                    unexpected = sorted(k for k in set(keys) if k not in DAILY)
                    if len(keys) != len(DAILY):
                        checks.put("W1", "FAIL", "keys=%d expected %d" % (len(keys), len(DAILY)))
                    elif unexpected:
                        checks.put("W1", "FAIL", "unexpected key %s %s" % unexpected[0])
                    elif dup:
                        checks.put("W1", "FAIL", "duplicate key %s %s" % dup[0])
                    else:
                        checks.put("W1", "PASS", "35 keys (5 report keys x 7 days), each once")
                else:
                    why = judge_table(a7, DAILY)
                    checks.put("W2", *(("FAIL", why) if why else
                                       ("PASS", "35 rows' sessions, ended, open and minutes equal the table")))
        if gate("R1"):
            checks.put("R1", *(("PASS", "%d = %d + %d" % (a1, a3, len(a2))) if a1 == a3 + len(a2) else
                               ("FAIL", "%d != %d + %d" % (a1, a3, len(a2)))))
        if gate("R2"):
            s_sessions = sum(r["sessions"] for r in a7)
            s_ended = sum(r["ended"] for r in a7)
            s_open = sum(r["open"] for r in a7)
            s_minutes = sum(r["minutes"] for r in a7 if r["minutes"] is not None)
            why = None
            if s_sessions != a3:
                why = "sessions sum=%d expected %d" % (s_sessions, a3)
            elif s_ended != a4[2]:
                why = "ended sum=%d expected %d" % (s_ended, a4[2])
            elif s_open != a3 - s_ended:
                why = "open sum=%d expected %d" % (s_open, a3 - s_ended)
            elif mode != "empty" and s_minutes != TOTAL_MINUTES:
                why = "minutes sum=%d expected %d" % (s_minutes, TOTAL_MINUTES)
            checks.put("R2", *(("FAIL", why) if why else
                               ("PASS", "sessions %d, ended %d, open %d, minutes %d" % (s_sessions, s_ended, s_open,
                                                                                        s_minutes))))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            nonzero = [("A%d" % i, v) for i, v in ((1, a1), (3, a3)) if v != 0]
            rows_left = [("A%d" % i, len(v)) for i, v in ((2, a2), (5, a5), (6, a6), (7, a7)) if v]
            if nonzero:
                checks.put("E1", "FAIL", ", ".join("%s=%d" % kv for kv in nonzero))
            elif rows_left:
                checks.put("E1", "FAIL", ", ".join("%s rows=%d" % kv for kv in rows_left))
            else:
                checks.put("E1", "PASS", "A1, A3 are 0; A2, A5, A6, A7 have no rows")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            want_table = dict(DAILY)
            want_table.update(MUTATION_DAILY)
            why = judge_table(a7, want_table)
            if why is None:
                sid, ld, off, dur = MUTATION_MOVED
                want = expected_named(sid)
                want.update({"local_date": date.fromisoformat(ld), "utc_offset_min": off, "duration_min": dur})
                want["started_s"] = named_by_id[sid][0]["started_s"] if len(named_by_id.get(sid, [])) == 1 else None
                why = judge_named(named_by_id, sid, want)
            if why is None:
                why = next((w for w in (judge_named(named_by_id, s, expected_named(s)) for s in sorted(NAMED)
                                        if s != MUTATION_MOVED[0]) if w), None)
            if why is None and moved != [MUTATION_MOVED[0]]:
                why = "moved=%s expected %s" % (",".join(moved) or "none", MUTATION_MOVED[0])
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "HX-CBD 04-04 79/77/2/2676 and 04-05 81/79/2/2766; S16-0578 2026-04-05 "
                                        "+660 56 min; the other 11 named rows unchanged; one MOVED line")))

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
            base = ["V0", "B1", "Q1", "N1", "N2"]
            business = base + (["T1", "T2", "T3", "W1", "W2"] if mode == "normal" else ["E1"])
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("S1", "S2", "S3")):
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
