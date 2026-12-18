"""Chapter 30 application: Chapter 29's hourly counts stopped in the middle of a batch, restarted on the same
checkpoint, and replayed from the raw events into a new checkpoint, with nothing counted twice.

Verified listing for b1-hx-ch30-ex01 (spec v3), chapter Section 30.4.2 (S1-S9). Run from the workspace root:
    python labs/ch30/healix_recovery.py [--empty | --mutation]
Imports recovery.py and eventtime.py from the directory of this file first, then labs/ch29/eventtime.py and
labs/ch28/streaming.py (Chapters 29 and 28's modules, unchanged), so that a copy of this application next to another
eventtime.py runs that module (ex02). Reads data/healix/ch29 and data/healix/ch30 (never written). Writes only under
output/ch30/<mode>/ (deleted and rewritten every run). The injected crash in run 2 is caught: it is the event the
chapter studies, not an application failure.
Exit 0 OK (mutation: the planted conflict found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import hashlib
import importlib
import json
import os
import shutil
import sys
import time
from collections import Counter
from datetime import datetime, timezone

# S1 Constants -------------------------------------------------------------------------------
RECOVERY_MODULE, EVENTTIME_MODULE, STREAM_MODULE = "recovery", "eventtime", "streaming"
APP_DIR = os.path.dirname(os.path.abspath(__file__))
EVENTTIME_DIR = os.path.join("labs", "ch29")
STREAM_DIR = os.path.join("labs", "ch28")
OUT_BASE = os.path.join("output", "ch30")
D29, D30 = os.path.join("data", "healix", "ch29"), os.path.join("data", "healix", "ch30")
EV = lambda n: os.path.join(D29 if n <= 6 else D30, "events-%02d.json" % n)  # noqa: E731
MUTATION_FILE = os.path.join(D30, "events-08-mutation.json")
EMPTY_FILE = os.path.join(D29, "events-empty.json")
REUSED_SHA256 = {  # Section 29.3
    "events-01.json": "285aab84df0b32150afb9e24cae4fc3876d72907f80502430b96bed662168cd6",
    "events-02.json": "d3175db267df90922e556e363c5db19181d934da715daa164fa3843a71883dbc",
    "events-03.json": "b5ce6833328452bbbd4f67804a731cc0283adbb206f621c198ff799b77e8aa4c",
    "events-04.json": "80b0a8a1a241cb5896f72d775279a0c427308f25d8835328764b8408e18af125",
    "events-05.json": "b5fe3de7c8750d00e83576fb157d8667cb27cf32f2d4839c485c1076df86ea08",
    "events-06.json": "388eec1d4b2a2cc09d3be5e11011072807576bb0293023ab3b2c7f480ff29955"}
RUN1 = {"normal": [EV(n) for n in range(1, 7)], "empty": [EMPTY_FILE], "mutation": [EV(n) for n in range(1, 7)]}
RUN2 = {"normal": [EV(7), EV(8)], "empty": [], "mutation": [EV(7), MUTATION_FILE]}
LINES = {"normal": [60, 64, 68, 70, 70, 68, 70, 30], "empty": [0], "mutation": [60, 64, 68, 70, 70, 68, 70, 30]}
PLANTED = ("events-08-mutation.json", 6, "E30-0036", ["status"], "events-07.json")
WANT_REDELIVERED = {"normal": 28, "empty": 0}
RECOVERY_NAMES = ("CRASH_BATCH", "InjectedCrash", "crash_after_write", "run_hourly", "log_facts", "uncommitted",
                  "offset_watermark", "state_versions", "replay_report")
EVENTTIME_NAMES = ("WATERMARK", "CLINIC_ZONE", "check_redeliveries", "deduplicated", "hourly_counts", "write_updates",
                   "hourly_table", "drop_report", "watermark_facts", "state_census")
STREAM_NAMES = ("EVENT_SCHEMA", "EVENT_KEYS", "check_lines", "drop_file", "event_stream", "checkpoint_census")
SHUFFLE_PARTITIONS = 4
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4",
               "spark.sql.streaming.schemaInference": "false",
               "spark.sql.streaming.noDataMicroBatches.enabled": "false",
               "spark.sql.streaming.statefulOperator.allowMultiple": "true", "WATERMARK": "2 hours", "CRASH_BATCH": "6"}
# Per-batch facts (Section 30.3): IDs, input, watermark used, dropped as too late, update rows.
WATERMARKS = ["1970-01-01T00:00:00.000Z"] + ["2026-04-07T%02d:59:00.000Z" % h for h in range(6, 13)]
BATCHES = list(zip(range(8), [60, 64, 68, 70, 70, 68, 70, 30], WATERMARKS, [0, 0, 0, 2, 2, 1, 2, 2],
                   [12, 12, 16, 15, 16, 15, 16, 13]))
EXPECTED_R1 = [b[:4] for b in BATCHES[:6]]
EXPECTED_R2 = [b[:4] for b in BATCHES[6:]]
EXPECTED_REPLAY = [b[:4] for b in BATCHES]
EXPECTED_LOG_CRASH = (list(range(7)), [b[4] for b in BATCHES[:7]], 0)
EXPECTED_LOG_FINAL = (list(range(8)), [b[4] for b in BATCHES], 0)
EXPECTED_CRASH = {"offsets": list(range(7)), "commits": list(range(6)), "uncommitted": [6], "paths": 7,
                  "watermark": 1775563140000}
EXPECTED_FINAL = {"offsets": list(range(8)), "commits": list(range(8)), "paths": 8,
                  "state": {0: [0, 1, 2, 3], 1: [0, 1, 2, 3]}}
STATUSES = ("attended", "cancelled", "did_not_attend", "rescheduled")
_HOURLY = {  # Sydney hour: BLK att can dna res, CBD ..., PAR ... (Section 30.3; a 0 cell is not a row)
    "2026-04-07 18:00": (12, 4, 2, 2, 12, 4, 2, 2, 12, 4, 2, 2), "2026-04-07 19:00": (12, 5, 2, 2, 13, 4, 3, 2, 13, 4, 2, 2),
    "2026-04-07 20:00": (13, 4, 2, 2, 14, 4, 2, 2, 12, 5, 2, 2), "2026-04-07 21:00": (12, 4, 2, 3, 13, 5, 2, 2, 12, 4, 3, 2),
    "2026-04-07 22:00": (12, 5, 2, 2, 13, 4, 2, 2, 13, 4, 2, 2), "2026-04-07 23:00": (13, 5, 2, 2, 12, 4, 3, 2, 12, 4, 2, 3),
    "2026-04-08 00:00": (14, 4, 2, 2, 13, 4, 2, 2, 13, 4, 2, 2), "2026-04-08 01:00": (3, 1, 1, 1, 4, 2, 0, 1, 5, 1, 1, 0)}
HOURLY = sorted((h, c, s, v[ci * 4 + si]) for h, v in _HOURLY.items()
                for ci, c in enumerate(("HX-BLK", "HX-CBD", "HX-PAR")) for si, s in enumerate(STATUSES)
                if v[ci * 4 + si])
EXPECTED_HOURLY = {"normal": HOURLY, "empty": []}
EXPECTED_RECOMPUTE = {"normal": (500, 472, 96, 472), "empty": (0, 0, 0, 0)}
EXPECTED_REPORT = {"normal": sorted([
    ("2026-04-07 17:00", "HX-BLK", "attended", 1, 0, 1), ("2026-04-07 17:00", "HX-PAR", "rescheduled", 1, 0, 1),
    ("2026-04-07 18:00", "HX-BLK", "attended", 13, 12, 1), ("2026-04-07 18:00", "HX-PAR", "attended", 13, 12, 1),
    ("2026-04-07 19:00", "HX-PAR", "attended", 14, 13, 1), ("2026-04-07 20:00", "HX-CBD", "attended", 15, 14, 1),
    ("2026-04-07 20:00", "HX-PAR", "attended", 13, 12, 1), ("2026-04-07 21:00", "HX-CBD", "attended", 14, 13, 1),
    ("2026-04-07 21:00", "HX-PAR", "cancelled", 5, 4, 1)]), "empty": []}
HOURLY_SCHEMA = [("events", "bigint"), ("facility_code", "string"), ("hour_local", "string"),
                 ("hour_start_utc", "timestamp"), ("status", "string")]
REPORT_SCHEMA = [("batch_events", "bigint"), ("facility_code", "string"), ("hour_local", "string"),
                 ("not_counted", "bigint"), ("status", "string"), ("stream_events", "bigint")]
REPLAY_REPORT_SCHEMA = [("facility_code", "string"), ("hour_local", "string"), ("live_events", "bigint"),
                        ("replay_events", "bigint"), ("status", "string")]
LABELS = (("Q-L1", "H, run 1 (files 1-6)"), ("Q-L2", "H, run 2, crash armed"),
          ("A1", "the live checkpoint and update log after the crash"), ("Q-L3", "H, run 3, the restart"),
          ("A2", "the live update log after the restart"), ("A3", "hourly_status_counts/, read back"),
          ("A4", "the batch recompute over the eight files"), ("A5", "late_drop_report/, read back"),
          ("Q-R", "H, the replay, new checkpoint"), ("A6", "the replay's update log and table"),
          ("A7", "replay_report/, read back"))
CHECK_ORDER = ("G0", "G1", "V0", "R1", "K1", "R2", "R3", "S1", "B1", "B2", "B3", "P1", "C1", "U1")
BUSINESS = ("G1", "B1", "B2", "B3", "P1")
STREAM = ("R1", "K1", "R2", "R3", "C1")
EMPTY_NOTE = "empty mode: a file with no rows is not evidence of a micro-batch"
USAGE = "usage: healix_recovery.py [--empty | --mutation]"


# S2 Arguments -------------------------------------------------------------------------------
def parse_args(argv):
    """Return the mode, or None for a usage error. Checked before Spark starts."""
    mode = None
    for arg in argv:
        if arg in ("--empty", "--mutation") and mode is None:
            mode = arg[2:]
        else:
            return None
    return mode or "normal"


class Checks:
    def __init__(self):
        self.results = {}

    def put(self, cid, status, detail=""):
        self.results[cid] = (status, detail)
        print(self.line(cid))
        sys.stdout.flush()

    def status(self, cid):
        return self.results.get(cid, ("SKIPPED", "not run"))[0]

    def line(self, cid):
        status, detail = self.results.get(cid, ("SKIPPED", "not run"))
        if status == "PASS":
            return "%s PASS" % cid + (" (%s)" % detail if detail else "")
        return "%s %s: %s" % (cid, status, detail)

    def first(self, cid, reasons, ok_text=""):
        self.put(cid, *(("FAIL", reasons[0]) if reasons else ("PASS", ok_text)))


def row_key(row):
    return tuple((v is None, "" if v is None else v) for v in row)


def fields(schema):
    return sorted((f.name, f.dataType.simpleString()) for f in schema.fields)


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def ms_iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def first_lines(error):
    """(the error's first line, the cause line or None). The cause line is the first line naming the exception
    with its message ("InjectedCrash: ..."), else the first line that contains InjectedCrash at all."""
    lines = (error or "").splitlines() or [""]
    cause = next((ln for ln in lines if "InjectedCrash: " in ln), None)
    return lines[0], cause or next((ln for ln in lines if "InjectedCrash" in ln), None)


def short(ids):
    return "[%d ... %d]" % (ids[0], ids[-1]) if len(ids) > 3 and ids == list(range(ids[0], ids[-1] + 1)) else str(ids)


def main(argv):
    mode = parse_args(argv)
    if mode is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    run1, run2 = RUN1[mode], RUN2[mode]
    outbox = run1 + run2

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(STREAM_DIR), os.path.abspath(EVENTTIME_DIR), APP_DIR):
        if where in sys.path:
            sys.path.remove(where)
        sys.path.insert(0, where)  # APP_DIR ends first, then labs/ch29, then labs/ch28
    mods = {}
    for mname, names in ((STREAM_MODULE, STREAM_NAMES), (EVENTTIME_MODULE, EVENTTIME_NAMES),
                         (RECOVERY_MODULE, RECOVERY_NAMES)):
        try:
            mods[mname] = importlib.import_module(mname)
        except Exception as exc:
            sys.stderr.write("IMPORT FAILED: %s %s\n" % (mname, exc.__class__.__name__))
            return 1
        for name in names:
            if not hasattr(mods[mname], name):
                sys.stderr.write("IMPORT FAILED: %s.%s\n" % (mname, name))
                return 1
    sm, et, rc = mods[STREAM_MODULE], mods[EVENTTIME_MODULE], mods[RECOVERY_MODULE]
    EVENT_SCHEMA, check_lines, drop_file, checkpoint_census = (sm.EVENT_SCHEMA, sm.check_lines, sm.drop_file,
                                                               sm.checkpoint_census)
    WATERMARK, CLINIC_ZONE, check_redeliveries = et.WATERMARK, et.CLINIC_ZONE, et.check_redeliveries
    hourly_counts, write_updates, hourly_table, drop_report = (et.hourly_counts, et.write_updates, et.hourly_table,
                                                               et.drop_report)
    watermark_facts, state_census = et.watermark_facts, et.state_census
    CRASH_BATCH, crash_after_write, run_hourly, log_facts = (rc.CRASH_BATCH, rc.crash_after_write, rc.run_hourly,
                                                             rc.log_facts)
    uncommitted, offset_watermark, state_versions, replay_report = (rc.uncommitted, rc.offset_watermark,
                                                                    rc.state_versions, rc.replay_report)
    print("MODULES recovery=%s eventtime=%s streaming=%s" % tuple(
        os.path.relpath(m.__file__) for m in (rc, et, sm)))

    # S3 the contract, without Spark, and the output directory -----------------------------------
    checks = Checks()
    g0, bad, n_lines, clinics_bad, reused = [], [], 0, [], 0
    for p, want in zip(outbox, LINES[mode]):
        name = os.path.basename(p)
        if not os.path.isfile(p):
            g0.append("%s missing" % name)
            continue
        try:
            bad_here = check_lines(p)
        except ValueError as exc:
            g0.append("%s %s" % (name, exc))
            continue
        with open(p, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
        n_lines += len(lines)
        if len(lines) != want:
            g0.append("%s lines=%d expected %d" % (name, len(lines), want))
        if name in REUSED_SHA256 and os.path.dirname(p) == D29:
            if sha256(p) != REUSED_SHA256[name]:
                g0.append("%s sha256 differs from Chapter 29" % name)
            else:
                reused += 1
        for ln, line in enumerate(lines, 1):
            if json.loads(line).get("facility_code") not in CLINIC_ZONE:
                clinics_bad.append((name, ln))
        bad.extend((name, ln, unk, mis) for ln, unk, mis in bad_here)
    print("OUTBOX %d files; %d lines; %d bad lines" % (len(outbox), n_lines, len(bad)))
    print("REUSED %d files match Chapter 29" % reused if reused else "REUSED 0 files")
    redelivered, conflicts = (0, []) if g0 else check_redeliveries(outbox)
    conflicts = [(os.path.basename(a), b, c, list(d), os.path.basename(e)) for a, b, c, d, e in conflicts]
    print("REDELIVERED %d lines; %d conflicts" % (redelivered, len(conflicts)))
    if g0:
        checks.put("G0", "FAIL", g0[0])
        print("STOPPED BEFORE THE STREAM: G0")
        print("VERIFY FAILED: G0")
        return 1
    checks.put("G0", "PASS")
    for name, ln, unk, mis in bad:
        print("BAD LINE %s:%d unknown=[%s] missing=[%s]" % (name, ln, ", ".join(unk), ", ".join(mis)))
    for path, ln, eid, diff, fpath in conflicts:
        print("CONFLICT %s:%d %s differs in [%s] from %s" % (path, ln, eid, ", ".join(diff), fpath))
    if mode == "mutation":
        if conflicts == [PLANTED] and not bad and not clinics_bad:
            checks.put("G1", "PASS", "planted conflict found: %s line %d" % (PLANTED[0], PLANTED[1]))
            print("STOPPED BEFORE THE STREAM: G1")
            print("MUTATION OK")
            return 0
        checks.put("G1", "FAIL", "expected exactly the planted conflict %s:%d; found %d bad lines, %d conflicts"
                   % (PLANTED[0], PLANTED[1], len(bad), len(conflicts)))
        print("STOPPED BEFORE THE STREAM: G1")
        print("VERIFY FAILED: G1")
        return 1
    want_redelivered = WANT_REDELIVERED[mode]
    if bad or clinics_bad or conflicts or redelivered != want_redelivered:
        if bad:
            name, ln, unk, mis = bad[0]
            detail = "%s:%d unknown=[%s] missing=[%s]" % (name, ln, ", ".join(unk), ", ".join(mis))
        elif clinics_bad:
            detail = "%s:%d facility_code not in CLINIC_ZONE" % clinics_bad[0]
        elif conflicts:
            detail = "%s:%d %s differs in [%s] from %s" % (conflicts[0][0], conflicts[0][1], conflicts[0][2],
                                                           ", ".join(conflicts[0][3]), conflicts[0][4])
        else:
            detail = "redelivered=%d expected %d" % (redelivered, want_redelivered)
        checks.put("G1", "FAIL", detail)
        print("STOPPED BEFORE THE STREAM: G1")
        print("VERIFY FAILED: G1")
        return 1
    checks.put("G1", "PASS")
    out = os.path.join(OUT_BASE, mode)
    resolved = os.path.realpath(out)
    if not resolved.endswith(os.sep + out):
        print("OUT FAIL: resolved path %s does not end in %s; nothing deleted" % (resolved, out))
        print("VERIFY FAILED: OUT")
        return 1
    if os.path.exists(resolved):
        shutil.rmtree(resolved)
    incoming = os.path.join(resolved, "incoming")
    replay_in = os.path.join(resolved, "data_replay_in")
    os.makedirs(incoming)
    replay_out = os.path.join(resolved, "replay")
    updates_dir = os.path.join(resolved, "window_updates")
    replay_updates_dir = os.path.join(replay_out, "window_updates")
    hourly_dir = os.path.join(resolved, "hourly_status_counts")
    replay_hourly_dir = os.path.join(replay_out, "hourly_status_counts")
    report_dir = os.path.join(resolved, "late_drop_report")
    replay_report_dir = os.path.join(resolved, "replay_report")
    ck = os.path.join(resolved, "checkpoints", "hourly")
    ck_replay = os.path.join(resolved, "checkpoints", "replay")

    # S4 session and V0 -------------------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch30-%s" % mode)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.sql.streaming.schemaInference", "false")
             .config("spark.sql.streaming.noDataMicroBatches.enabled", "false")
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.master": sc.master}
        for k in ("spark.sql.session.timeZone", "spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions",
                  "spark.sql.streaming.schemaInference", "spark.sql.streaming.noDataMicroBatches.enabled",
                  "spark.sql.streaming.statefulOperator.allowMultiple"):
            settings[k] = conf(k)
        settings["WATERMARK"] = WATERMARK
        settings["CRASH_BATCH"] = CRASH_BATCH
        print("PySpark %s (Spark %s), master %s, mode %s" % (pyspark.__version__, spark.version, sc.master, mode))
        print("uiWebUrl %s" % sc.uiWebUrl)
        print("WATERMARK %s" % WATERMARK)
        print("CRASH_BATCH %s" % CRASH_BATCH)
        for k, v in settings.items():
            print("  %-52s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        checks.first("V0", v0)
        if v0:
            print("VERIFY FAILED: V0")
            return 1

        def group(label):
            sc.setJobGroup("ch30-%s" % label, "%s %s" % (label, dict(LABELS)[label]))

        def ungroup():
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)

        clock = [time.time() - 900]

        def drop(paths, folder):
            for p in paths:
                clock[0] += 10
                drop_file(p, folder, clock[0])

        def read_log(path):
            """Collected update-log rows ([] when the directory does not exist) and the DataFrame or None."""
            if not os.path.isdir(path):
                return [], None
            df = spark.read.parquet(path)
            return df.collect(), df

        def batch_lines(label, progress, log_rows):
            per = Counter(r["batch_id"] for r in log_rows)
            try:
                facts = watermark_facts(progress)
            except ValueError as exc:
                print("BATCH %s facts unreadable: %s" % (label, exc))
                return None
            for bid, n_in, wm, dropped in facts:
                print("BATCH %s id=%s input=%s watermark=%s dropped=%s updated=%d" % (label, bid, n_in, wm or "none",
                                                                                     dropped, per.get(bid, 0)))
            return facts

        def log_line(label, facts_):
            ids, rows, dup = facts_
            print("%s batches=%s rows=%s (%d) duplicates=%d" % (label, short(ids), rows, sum(rows), dup))

        # S5 the live runs ----------------------------------------------------------------------------
        drop(run1, incoming)
        print("RUN 1 DROPPED %s" % " ".join(os.path.basename(p) for p in run1))
        sys.stdout.flush()
        group("Q-L1")
        prog1, err1 = run_hourly(spark, incoming, ck, write_updates(resolved))
        ungroup()
        if err1:
            print("ERROR run1: %s" % first_lines(err1)[0])
        log1, _ = read_log(updates_dir)
        facts1 = batch_lines("run1", prog1, log1)
        prog2, err2, prog3, err3, facts3 = [], None, [], None, None
        census_crash, unc, wm6, log_crash, sv_crash, offsets6 = None, None, None, None, None, None
        if mode == "empty":
            print("RUN 2 SKIPPED: empty mode")
        else:
            drop(run2, incoming)
            print("RUN 2 DROPPED %s" % " ".join(os.path.basename(p) for p in run2))
            sys.stdout.flush()
            group("Q-L2")
            prog2, err2 = run_hourly(spark, incoming, ck, crash_after_write(write_updates(resolved)))
            ungroup()
            if err2:
                first, cause = first_lines(err2)
                print("CRASH run2: %s" % first)
                print("CRASH run2 cause: %s" % (cause or "none"))
            else:
                print("CRASH run2: none")
            p2 = [p for p in prog2 if "batchId" in p]
            print("PROGRESS run2: %s" % ("none" if not p2 else json.dumps(p2, sort_keys=True, default=str)))
            group("A1")
            census_crash = checkpoint_census(ck)
            unc = uncommitted(census_crash)
            try:
                wm6 = offset_watermark(ck, CRASH_BATCH)
                with open(os.path.join(ck, "offsets", str(CRASH_BATCH)), encoding="utf-8") as fh:
                    offsets6 = fh.read().splitlines()[:3]
            except (OSError, ValueError, KeyError, IndexError) as exc:
                wm6, offsets6 = None, ["unreadable: %s" % exc]
            log_crash_rows, _ = read_log(updates_dir)
            log_crash = log_facts(log_crash_rows)
            sv_crash = state_versions(ck)
            ungroup()
            print("CHECKPOINT after crash offsets=%s commits=%s uncommitted=%s paths=%d watermark(%d)=%s" % (
                census_crash["offsets"], census_crash["commits"], unc, census_crash["paths"], CRASH_BATCH,
                ms_iso(wm6) if wm6 is not None else "none"))
            log_line("UPDATE LOG after crash", log_crash)
            print("RECORDED state versions after crash %s" % sv_crash)
            group("Q-L3")
            prog3, err3 = run_hourly(spark, incoming, ck, write_updates(resolved))
            ungroup()
            if err3:
                first, cause = first_lines(err3)
                print("ERROR run3: %s" % first)
                print("ERROR run3 cause: %s" % (cause or "none"))
        group("A2")
        log_final_rows, log_df = read_log(updates_dir)
        live_log_raw = list(log_final_rows)  # P1 compares the raw rows on disk
        log_final = log_facts(log_final_rows)
        ungroup()
        if mode != "empty":
            facts3 = batch_lines("run3", prog3, log_final_rows)
            log_line("UPDATE LOG after restart", log_final)
        sv_final = state_versions(ck)

        # S6 the outputs ---------------------------------------------------------------------------------
        hourly_struct = T.StructType([T.StructField("hour_start_utc", T.TimestampType()),
                                      T.StructField("hour_local", T.StringType()),
                                      T.StructField("facility_code", T.StringType()),
                                      T.StructField("status", T.StringType()),
                                      T.StructField("events", T.LongType())])
        group("A3")
        (hourly_table(log_df) if log_df is not None else spark.createDataFrame([], hourly_struct)) \
            .write.mode("overwrite").parquet(hourly_dir)
        a3_df = spark.read.parquet(hourly_dir)
        a3 = sorted(((r["hour_local"], r["facility_code"], r["status"], r["events"]) for r in a3_df.collect()),
                    key=row_key)
        print("HOURLY %d rows, total %d" % (len(a3), sum(r[3] for r in a3)))
        ungroup()
        group("A4")
        raw = spark.read.schema(EVENT_SCHEMA).option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX").json(outbox)
        first_w = Window.partitionBy("event_id").orderBy(F.col("emitted_at_utc").asc(), F.col("source_sequence").asc())
        first_deliveries = raw.withColumn("_r", F.row_number().over(first_w)).where(F.col("_r") == 1).drop("_r")
        a4_df = hourly_counts(first_deliveries)
        a4 = a4_df.collect()
        a4_facts = (raw.count(), raw.select("event_id").distinct().count(), len(a4), sum(r["events"] for r in a4))
        print("BATCH RECOMPUTE %d lines, %d events, %d rows, total %d" % a4_facts)
        ungroup()
        group("A5")
        drop_report(a4_df, a3_df).write.mode("overwrite").parquet(report_dir)
        a5_df = spark.read.parquet(report_dir)
        a5 = sorted(((r["hour_local"], r["facility_code"], r["status"], r["batch_events"], r["stream_events"],
                      r["not_counted"]) for r in a5_df.collect()), key=row_key)
        print("LATE DROP REPORT %d rows, not counted %d" % (len(a5), sum(r[5] for r in a5)))
        for r in a5:
            print("  REPORT %s %s %s batch=%d stream=%d not_counted=%d" % r)
        ungroup()

        # S7 the replay ------------------------------------------------------------------------------------
        prog_r, err_r, facts_r, a6_rows, a6_df = [], None, None, [], None
        a7, a7_df, replay_table_df = None, None, None
        if mode != "empty":
            os.makedirs(replay_in)
            drop(outbox, replay_in)
            print("REPLAY DROPPED %s" % " ".join(os.path.basename(p) for p in outbox))
            sys.stdout.flush()
            group("Q-R")
            prog_r, err_r = run_hourly(spark, replay_in, ck_replay, write_updates(replay_out))
            ungroup()
            if err_r:
                print("ERROR replay: %s" % first_lines(err_r)[0])
            group("A6")
            a6_rows, a6_df = read_log(replay_updates_dir)
            facts_r = batch_lines("replay", prog_r, a6_rows)
            if a6_df is not None:
                log_line("REPLAY LOG", log_facts(a6_rows))
                hourly_table(a6_df).write.mode("overwrite").parquet(replay_hourly_dir)
                replay_table_df = spark.read.parquet(replay_hourly_dir)
            else:
                print("REPLAY LOG missing: %s" % os.path.relpath(replay_updates_dir))
            ungroup()
            if replay_table_df is not None:
                group("A7")
                replay_report(a3_df, replay_table_df).write.mode("overwrite").parquet(replay_report_dir)
                a7_df = spark.read.parquet(replay_report_dir)
                a7 = sorted(((r["hour_local"], r["facility_code"], r["status"], r["live_events"], r["replay_events"])
                             for r in a7_df.collect()), key=row_key)
                print("REPLAY REPORT %d rows differing" % len(a7))
                for r in a7:
                    print("  DIFF %s %s %s live=%d replay=%d" % r)
                ungroup()
        cc = checkpoint_census(ck)
        st = state_census(ck)
        print("CHECKPOINT hourly offsets=%s commits=%s paths=%d state=%s" % (
            short(cc["offsets"]) if cc["offsets"] else [], short(cc["commits"]) if cc["commits"] else [],
            cc["paths"], st))
        if mode != "empty":
            cr = checkpoint_census(ck_replay)
            st_r = state_census(ck_replay)
            print("CHECKPOINT replay offsets=%s commits=%s paths=%d state=%s" % (
                short(cr["offsets"]) if cr["offsets"] else [], short(cr["commits"]) if cr["commits"] else [],
                cr["paths"], st_r))

        # S8 checks ---------------------------------------------------------------------------------------
        exp_mode = "empty" if mode == "empty" else "normal"
        as4 = lambda facts: [tuple(f) for f in facts] if facts is not None else None  # noqa: E731

        def batch_reason(facts, want):
            got = as4(facts)
            if got == [tuple(w) for w in want]:
                return None
            got = got or []
            return "ids=%s input=%s watermark=%s dropped=%s" % ([f[0] for f in got], [f[1] for f in got],
                                                               [f[2] or "none" for f in got], [f[3] for f in got])
        # R1
        if mode == "empty":
            checks.put("R1", "INCONCLUSIVE", EMPTY_NOTE)
        elif not facts1:
            checks.put("R1", "INCONCLUSIVE", "no progress entries with a batch ID")
        else:
            r = batch_reason(facts1, EXPECTED_R1)
            checks.first("R1", [r] if r else [], "6 batches, no seventh")
        # K1
        if mode == "empty":
            checks.put("K1", "INCONCLUSIVE", EMPTY_NOTE)
        elif not err2:
            checks.put("K1", "FAIL", "no crash")
        else:
            ok_err = "InjectedCrash" in err2 and ("batch %d" % CRASH_BATCH) in err2
            p2 = [p for p in prog2 if "batchId" in p]
            got = {"offsets": census_crash["offsets"], "commits": census_crash["commits"], "uncommitted": unc,
                   "paths": census_crash["paths"], "watermark": wm6}
            if not ok_err or p2 or got != EXPECTED_CRASH or log_crash != EXPECTED_LOG_CRASH:
                checks.put("K1", "FAIL", "error=%s offsets=%s commits=%s watermark=%s log=%s" % (
                    "ok" if ok_err and not p2 else ("progress=%d" % len(p2) if ok_err else first_lines(err2)[0]),
                    census_crash["offsets"], census_crash["commits"], wm6,
                    "batches=%s rows=%s duplicates=%d paths=%d uncommitted=%s" % (
                        short(log_crash[0]) if log_crash[0] else [], log_crash[1], log_crash[2],
                        census_crash["paths"], unc)))
            else:
                checks.put("K1", "PASS", "offsets [0 ... 6], commits [0 ... 5], uncommitted [6], watermark(6) %d, "
                                         "7 paths, log 102 rows" % wm6)
        # R2
        if mode == "empty":
            checks.put("R2", "INCONCLUSIVE", EMPTY_NOTE)
        elif err3:
            first, cause = first_lines(err3)
            checks.put("R2", "FAIL", "restart error %s" % (cause or first))
        else:
            r = batch_reason(facts3, EXPECTED_R2)
            checks.first("R2", [r] if r else [], "IDs [6, 7], watermarks 11:59 and 12:59, dropped [2, 2]")
        # R3
        if mode == "empty":
            checks.put("R3", "INCONCLUSIVE", EMPTY_NOTE)
        else:
            checks.first("R3", ["log batches=%s rows=%s duplicates=%d" % (
                short(log_final[0]) if log_final[0] else [], log_final[1], log_final[2])]
                if log_final != EXPECTED_LOG_FINAL else [], "115 rows, 0 duplicate keys")
        # S1
        s1 = []
        if fields(a3_df.schema) != HOURLY_SCHEMA:
            s1.append("hourly_status_counts %s" % a3_df.schema.simpleString())
        if replay_table_df is not None and fields(replay_table_df.schema) != HOURLY_SCHEMA:
            s1.append("replay/hourly_status_counts %s" % replay_table_df.schema.simpleString())
        if fields(a5_df.schema) != REPORT_SCHEMA:
            s1.append("late_drop_report %s" % a5_df.schema.simpleString())
        if a7_df is not None and fields(a7_df.schema) != REPLAY_REPORT_SCHEMA:
            s1.append("replay_report %s" % a7_df.schema.simpleString())
        checks.first("S1", s1)
        # B1
        want_h = EXPECTED_HOURLY[exp_mode]
        missing, extra_h = Counter(want_h) - Counter(a3), Counter(a3) - Counter(want_h)
        checks.first("B1", ["hourly missing=%d extra=%d" % (sum(missing.values()), sum(extra_h.values()))]
                     if missing or extra_h else [], "%d rows, total %d" % (len(a3), sum(r[3] for r in a3)))
        # B2
        spark_dropped = sum(f[3] for f in (facts1 or []) + (facts3 or []))
        nc = sum(r[5] for r in a5)
        reasons = []
        if a4_facts != EXPECTED_RECOMPUTE[exp_mode]:
            reasons.append("recompute lines=%d events=%d rows=%d total=%d expected %s" % (
                a4_facts + (EXPECTED_RECOMPUTE[exp_mode],)))
        if a5 != EXPECTED_REPORT[exp_mode] or (mode != "empty" and nc != spark_dropped):
            reasons.append("report rows=%d not_counted=%d spark_dropped=%d" % (len(a5), nc, spark_dropped))
        checks.first("B2", reasons, "report %d rows, not counted %d = Spark's dropped %d" % (len(a5), nc,
                                                                                          spark_dropped))
        # B3
        counted = sum(r[3] for r in a3)
        negative = sum(1 for r in a5 if r[5] < 0)
        if counted + nc != a4_facts[1] or negative:
            checks.put("B3", "FAIL", "counted=%d reported=%d events=%d negative_rows=%d" % (counted, nc, a4_facts[1],
                                                                                         negative))
        else:
            checks.put("B3", "PASS", "%d counted + %d reported = %d events" % (counted, nc, a4_facts[1]))
        # P1
        if mode == "empty":
            checks.put("P1", "NOT JUDGED", "empty mode")
        else:
            reasons = []
            r = batch_reason(facts_r, EXPECTED_REPLAY)
            live_facts = (as4(facts1) or []) + (as4(facts3) or [])
            if as4(facts_r) != live_facts:
                reasons.append("replay batches differs: %s" % (r or "live %s" % live_facts))
            if a6_df is None:
                reasons.append("replay log missing")
            else:
                key = lambda rows: Counter((x["batch_id"], x["hour_local"], x["facility_code"], x["status"],  # noqa: E731
                                            x["events"]) for x in rows)
                live_log, rep_log = key(live_log_raw), key(a6_rows)
                if live_log != rep_log:
                    diff = sorted(set(k[0] for k in (live_log - rep_log) + (rep_log - live_log)))
                    reasons.append("replay log differs: batch %s" % ", ".join(str(b) for b in diff))
            if a7 is not None and a7:
                reasons.append("replay report rows=%d" % len(a7))
            elif a7 is None and a6_df is not None:
                reasons.append("replay report missing")
            checks.first("P1", reasons, "replay batches, log and table equal the live ones; 0 rows differing")
        # C1
        if mode == "empty":
            checks.put("C1", "INCONCLUSIVE", EMPTY_NOTE)
        else:
            reasons = []
            for name, census, stc in (("hourly", cc, st), ("replay", cr, st_r)):
                got = {"offsets": census["offsets"], "commits": census["commits"], "paths": census["paths"],
                       "state": stc}
                for what in ("offsets", "commits", "paths", "state"):
                    if got[what] != EXPECTED_FINAL[what]:
                        reasons.append("%s %s=%s expected %s" % (name, what, got[what], EXPECTED_FINAL[what]))
            checks.first("C1", reasons)

        # U1 records ------------------------------------------------------------------------------------
        for label, progress in (("Q-L1", prog1), ("Q-L2", prog2), ("Q-L3", prog3), ("Q-R", prog_r)):
            for p in progress:
                if "batchId" not in p:
                    continue
                ops = p.get("stateOperators") or []
                print("RECORDED %s batch=%s triggerExecution=%sms operators=%s" % (
                    label, p["batchId"], (p.get("durationMs") or {}).get("triggerExecution"),
                    [{k: o.get(k) for k in ("operatorName", "numRowsTotal", "numRowsUpdated", "memoryUsedBytes")}
                     for o in ops]))
        print("RECORDED state versions after crash %s after restart %s replay %s" % (
            sv_crash, sv_final, state_versions(ck_replay) if mode != "empty" else None))
        if offsets6 is not None:
            print("RECORDED offsets/%d first three lines:" % CRASH_BATCH)
            for line in offsets6:
                print("  | " + line)
        if err2:
            print("RECORDED Q-L2 error text in full:")
            for line in err2.splitlines():
                print("  | " + line)
        for label, progress in (("Q-L1", prog1), ("Q-L2", prog2), ("Q-L3", prog3), ("Q-R", prog_r)):
            print("PROGRESS JSON %s: %s" % (label, json.dumps(progress, sort_keys=True, default=str)))
        checks.put("U1", "RECORDED", "durations, state rows and memory, state versions, offsets/6, Q-L2's error "
                                     "text; not judged")

        # S9 summary and exit --------------------------------------------------------------------------
        print("SUMMARY " + " ".join("%s=%s" % (c, checks.status(c).replace(" ", "_")) for c in CHECK_ORDER))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) in ("INCONCLUSIVE", "SKIPPED")]
        passed = lambda ids: all(checks.status(c) in ("PASS", "NOT JUDGED") for c in ids)  # noqa: E731
        business, stream = passed(BUSINESS), passed(STREAM)
        if business:
            print("BUSINESS OK")
        if stream:
            print("STREAM OK")
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif business and stream and passed(("V0", "S1")):
            print("VERIFY OK")
            code = 0
        else:
            print("VERIFY INCONCLUSIVE: summary incomplete")
            code = 3
        sys.stdout.flush()
        return code
    finally:
        for q_ in list(spark.streams.active):
            try:
                q_.stop()
            except Exception:
                pass
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
