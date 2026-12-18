"""Chapter 29 application: hourly status counts by event time that wait two hours for a late event, remove the
redelivered copies, and report the events that came later.

Verified listing for b1-hx-ch29-ex01 (spec v2), chapter Section 29.4.2 (S1-S9). Run from the workspace root:
    python labs/ch29/healix_late.py [--empty | --mutation] [--pause]
Imports labs/ch29/eventtime.py from the directory of this file (so a copy of this application next to another
eventtime.py runs that module, ex02) and labs/ch28/streaming.py (Chapter 28's module, unchanged).
Writes only under output/ch29/<mode>/ (deleted and rewritten every run).
Exit 0 OK (mutation: the planted conflict found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import contextlib
import importlib
import io
import json
import os
import shutil
import sys
import time
from collections import Counter

# S1 Constants -------------------------------------------------------------------------------
EVENTTIME_MODULE, STREAM_MODULE = "eventtime", "streaming"
EVENTTIME_DIR = os.path.dirname(os.path.abspath(__file__))
STREAM_DIR = os.path.join("labs", "ch28")
OUT_BASE = os.path.join("output", "ch29")
D = os.path.join("data", "healix", "ch29")
EV = lambda n: os.path.join(D, "events-%02d.json" % n)  # noqa: E731
MUTATION_FILE = os.path.join(D, "events-04-mutation.json")
EMPTY_FILE = os.path.join(D, "events-empty.json")
OUTBOX = {"normal": [EV(n) for n in range(1, 7)], "empty": [EMPTY_FILE],
          "mutation": [EV(1), EV(2), EV(3), MUTATION_FILE, EV(5), EV(6)]}
LINES = {"normal": [60, 64, 68, 70, 70, 68], "empty": [0], "mutation": [60, 64, 68, 70, 70, 68]}
PLANTED = ("events-04-mutation.json", 6, "E29-0154", ["status"], "events-03.json")
EVENTTIME_NAMES = ("WATERMARK", "CLINIC_ZONE", "check_redeliveries", "deduplicated", "hourly_counts", "write_updates",
                   "hourly_table", "drop_report", "watermark_facts", "state_census")
STREAM_NAMES = ("EVENT_SCHEMA", "EVENT_KEYS", "check_lines", "drop_file", "event_stream", "checkpoint_census")
SHUFFLE_PARTITIONS = 4
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4",
               "spark.sql.streaming.schemaInference": "false",
               "spark.sql.streaming.noDataMicroBatches.enabled": "true",
               "spark.sql.streaming.statefulOperator.allowMultiple": "true", "WATERMARK": "2 hours"}
# R1: the batches with input (Section 29.3).
EXPECTED_R1 = ([0, 1, 2, 3, 4, 5], [60, 64, 68, 70, 70, 68],
               ["1970-01-01T00:00:00.000Z"] + ["2026-04-07T%02d:59:00.000Z" % h for h in (6, 7, 8, 9, 10)],
               [0, 0, 0, 2, 2, 1])
EXTRA_BATCH_ID = 6
EXPECTED_R2 = ([0, 1, 2, 3, 4, 5], [12, 12, 16, 15, 16, 15])
STATUSES = ("attended", "cancelled", "did_not_attend", "rescheduled")
_HOURLY = {  # hour (Sydney): BLK att can dna res, CBD ..., PAR ... (Section 29.3)
    18: (12, 4, 2, 2, 12, 4, 2, 2, 12, 4, 2, 2), 19: (12, 5, 2, 2, 13, 4, 3, 2, 13, 4, 2, 2),
    20: (13, 4, 2, 2, 14, 4, 2, 2, 12, 5, 2, 2), 21: (12, 4, 2, 3, 13, 5, 2, 2, 12, 4, 3, 2),
    22: (12, 5, 2, 2, 13, 4, 2, 2, 13, 4, 2, 2), 23: (12, 4, 2, 2, 12, 4, 2, 2, 12, 4, 2, 2)}
HOURLY = sorted(("2026-04-07 %02d:00" % h, c, s, v[ci * 4 + si])
                for h, v in _HOURLY.items() for ci, c in enumerate(("HX-BLK", "HX-CBD", "HX-PAR"))
                for si, s in enumerate(STATUSES))
EXPECTED_HOURLY = {"normal": HOURLY, "empty": []}
EXPECTED_RECOMPUTE = {"normal": (400, 380, 74, 380), "empty": (0, 0, 0, 0)}
EXPECTED_REPORT = {"normal": sorted([("2026-04-07 17:00", "HX-BLK", "attended", 1, 0, 1),
                                     ("2026-04-07 17:00", "HX-PAR", "rescheduled", 1, 0, 1),
                                     ("2026-04-07 18:00", "HX-BLK", "attended", 13, 12, 1),
                                     ("2026-04-07 18:00", "HX-PAR", "attended", 13, 12, 1),
                                     ("2026-04-07 19:00", "HX-PAR", "attended", 14, 13, 1)]), "empty": []}
EXPECTED_SOURCES = 6
STATE_OPERATORS = {0: [0, 1, 2, 3], 1: [0, 1, 2, 3]}
HOURLY_SCHEMA = [("events", "bigint"), ("facility_code", "string"), ("hour_local", "string"),
                 ("hour_start_utc", "timestamp"), ("status", "string")]
REPORT_SCHEMA = [("batch_events", "bigint"), ("facility_code", "string"), ("hour_local", "string"),
                 ("not_counted", "bigint"), ("status", "string"), ("stream_events", "bigint")]
PLAN_NAMES = ("EventTimeWatermark", "Deduplicate", "StateStoreRestore", "StateStoreSave")
LABELS = (("Q-H", "H, the hourly query"), ("A1", "the update log window_updates/"),
          ("A2", "hourly_status_counts/, read back"), ("A3", "the batch recompute over the outbox files"),
          ("A4", "late_drop_report/, read back"))
CHECK_ORDER = ("G0", "G1", "V0", "R1", "R2", "S1", "B1", "B2", "B3", "C1", "U1", "U2")
BUSINESS = ("G1", "B1", "B2", "B3")
STREAM = ("R1", "R2", "C1", "U1")
EMPTY_NOTE = "empty mode: a file with no rows is not evidence of a micro-batch"
USAGE = "usage: healix_late.py [--empty | --mutation] [--pause]"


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


def source_basenames(checkpoint):
    d = os.path.join(checkpoint, "sources", "0")
    names = []
    if not os.path.isdir(d):
        return names
    for n in sorted(x for x in os.listdir(d) if x.isdigit()):
        with open(os.path.join(d, n), encoding="utf-8") as fh:
            for line in fh.read().splitlines()[1:]:
                if line.strip():
                    names.append(os.path.basename(json.loads(line)["path"]))
    return names


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    outbox = OUTBOX[mode]

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(STREAM_DIR), EVENTTIME_DIR):
        if where not in sys.path:
            sys.path.insert(1, where)
    mods = {}
    for mname, names in ((STREAM_MODULE, STREAM_NAMES), (EVENTTIME_MODULE, EVENTTIME_NAMES)):
        try:
            mods[mname] = importlib.import_module(mname)
        except Exception as exc:
            sys.stderr.write("IMPORT FAILED: %s %s\n" % (mname, exc.__class__.__name__))
            return 1
        for name in names:
            if not hasattr(mods[mname], name):
                sys.stderr.write("IMPORT FAILED: %s.%s\n" % (mname, name))
                return 1
    sm, et = mods[STREAM_MODULE], mods[EVENTTIME_MODULE]
    EVENT_SCHEMA, EVENT_KEYS, check_lines, drop_file = sm.EVENT_SCHEMA, sm.EVENT_KEYS, sm.check_lines, sm.drop_file
    event_stream, checkpoint_census = sm.event_stream, sm.checkpoint_census
    WATERMARK, CLINIC_ZONE, check_redeliveries, deduplicated = (et.WATERMARK, et.CLINIC_ZONE, et.check_redeliveries,
                                                                et.deduplicated)
    hourly_counts, write_updates, hourly_table, drop_report = (et.hourly_counts, et.write_updates, et.hourly_table,
                                                               et.drop_report)
    watermark_facts, state_census = et.watermark_facts, et.state_census
    _ = EVENT_KEYS

    # S3 the contract, without Spark, and the output directory -----------------------------------
    checks = Checks()
    g0, bad, n_lines, clinics_bad = [], [], 0, []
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
        for ln, line in enumerate(lines, 1):
            if json.loads(line).get("facility_code") not in CLINIC_ZONE:
                clinics_bad.append((name, ln))
        bad.extend((name, ln, unk, mis) for ln, unk, mis in bad_here)
    print("OUTBOX %d files; %d lines; %d bad lines" % (len(outbox), n_lines, len(bad)))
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
    want_redelivered = 20 if mode == "normal" else 0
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
    os.makedirs(incoming)
    updates_dir = os.path.join(resolved, "window_updates")
    hourly_dir = os.path.join(resolved, "hourly_status_counts")
    report_dir = os.path.join(resolved, "late_drop_report")
    ck = os.path.join(resolved, "checkpoints", "hourly")

    # S4 session and V0 -------------------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch29-%s" % mode)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.sql.streaming.schemaInference", "false")
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    active = []
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.master": sc.master}
        for k in ("spark.sql.session.timeZone", "spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions",
                  "spark.sql.streaming.schemaInference", "spark.sql.streaming.noDataMicroBatches.enabled",
                  "spark.sql.streaming.statefulOperator.allowMultiple"):
            settings[k] = conf(k)
        settings["WATERMARK"] = WATERMARK
        print("PySpark %s (Spark %s), master %s, mode %s" % (pyspark.__version__, spark.version, sc.master, mode))
        print("uiWebUrl %s" % sc.uiWebUrl)
        print("WATERMARK %s" % WATERMARK)
        for k, v in settings.items():
            print("  %-52s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        checks.first("V0", v0)
        if v0:
            print("VERIFY FAILED: V0")
            return 1
        ui_url = sc.uiWebUrl

        def group(label):
            sc.setJobGroup("ch29-%s" % label, "%s %s" % (label, dict(LABELS)[label]))

        def ungroup():
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)

        # S5 the stream ------------------------------------------------------------------------------
        clock = time.time() - 600
        for p in outbox:
            clock += 10
            drop_file(p, incoming, clock)
        print("DROPPED %s" % " ".join(os.path.basename(p) for p in outbox))
        sys.stdout.flush()
        group("Q-H")
        q = (hourly_counts(deduplicated(event_stream(spark, incoming))).writeStream.queryName("hourly")
             .outputMode("update").foreachBatch(write_updates(resolved))
             .option("checkpointLocation", ck).trigger(availableNow=True).start())
        active.append(q)
        q.awaitTermination()
        progress = list(q.recentProgress)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            q.explain()
        plan = buf.getvalue()
        active.remove(q)
        ungroup()

        # S6 the outputs ---------------------------------------------------------------------------------
        group("A1")
        if os.path.isdir(updates_dir):
            a1_df = spark.read.parquet(updates_dir)
            a1 = [(r["batch_id"], r["hour_local"], r["facility_code"], r["status"], r["events"])
                  for r in a1_df.collect()]
        else:
            a1_df, a1 = None, []
        per_batch = Counter(r[0] for r in a1)
        ungroup()
        facts, facts_error = [], None
        try:
            facts = watermark_facts(progress)
        except ValueError as exc:
            facts_error = str(exc)
        for bid, n_in, wm, dropped in facts:
            print("BATCH id=%s input=%s watermark=%s dropped=%s updated=%d" % (bid, n_in, wm or "none", dropped,
                                                                              per_batch.get(bid, 0)))
        if facts_error:
            print("BATCH facts unreadable: %s" % facts_error)
        print("UPDATE LOG %d rows in %d batches" % (len(a1), len(per_batch)))
        group("A2")
        hourly_struct = T.StructType([T.StructField("hour_start_utc", T.TimestampType()),
                                      T.StructField("hour_local", T.StringType()),
                                      T.StructField("facility_code", T.StringType()),
                                      T.StructField("status", T.StringType()),
                                      T.StructField("events", T.LongType())])
        h_df = hourly_table(a1_df) if a1_df is not None else spark.createDataFrame([], hourly_struct)
        h_df.write.mode("overwrite").parquet(hourly_dir)
        a2_df = spark.read.parquet(hourly_dir)
        a2 = sorted(((r["hour_local"], r["facility_code"], r["status"], r["events"]) for r in a2_df.collect()),
                    key=row_key)
        print("HOURLY %d rows, total %d" % (len(a2), sum(r[3] for r in a2)))
        ungroup()
        group("A3")
        raw = spark.read.schema(EVENT_SCHEMA).option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX").json(outbox)
        first = Window.partitionBy("event_id").orderBy(F.col("emitted_at_utc").asc(), F.col("source_sequence").asc())
        first_deliveries = raw.withColumn("_r", F.row_number().over(first)).where(F.col("_r") == 1).drop("_r")
        a3_df = hourly_counts(first_deliveries)
        a3 = a3_df.collect()
        a3_lines = raw.count()
        a3_events = raw.select("event_id").distinct().count()
        a3_facts = (a3_lines, a3_events, len(a3), sum(r["events"] for r in a3))
        print("BATCH RECOMPUTE %d lines, %d events, %d rows, total %d" % a3_facts)
        ungroup()
        group("A4")
        drop_report(a3_df, a2_df).write.mode("overwrite").parquet(report_dir)
        a4_df = spark.read.parquet(report_dir)
        a4 = sorted(((r["hour_local"], r["facility_code"], r["status"], r["batch_events"], r["stream_events"],
                      r["not_counted"]) for r in a4_df.collect()), key=row_key)
        print("LATE DROP REPORT %d rows, not counted %d" % (len(a4), sum(r[5] for r in a4)))
        for r in a4:
            print("  REPORT %s %s %s batch=%d stream=%d not_counted=%d" % r)
        ungroup()
        cc = checkpoint_census(ck)
        st = state_census(ck)
        print("CHECKPOINT hourly offsets=%s commits=%s sources=%s paths=%d state=%s" % (
            cc["offsets"], cc["commits"], cc["sources"], cc["paths"], st))

        # S7 checks ---------------------------------------------------------------------------------------
        exp_mode = "empty" if mode == "empty" else "normal"
        if mode == "empty":
            checks.put("R1", "INCONCLUSIVE", EMPTY_NOTE)
        elif facts_error or not facts:
            checks.put("R1", "INCONCLUSIVE", facts_error or "no progress entries with a batch ID")
        else:
            with_input = [f for f in facts if f[1] > 0]
            extra = [f for f in facts if f[1] == 0]
            got = ([f[0] for f in with_input], [f[1] for f in with_input], [f[2] for f in with_input],
                   [f[3] for f in with_input])
            reasons = []
            if any(f[2] is None for f in with_input):
                reasons.append("ids=%s watermark=none" % got[0])
            if got != EXPECTED_R1:
                reasons.append("ids=%s input=%s watermark=%s dropped=%s" % got)
            if len(extra) > 1 or any(f[0] != EXTRA_BATCH_ID for f in extra):
                reasons.append("entries without input=%s expected at most one with ID %d" % (
                    [f[0] for f in extra], EXTRA_BATCH_ID))
            checks.first("R1", reasons, "%d batches with input%s" % (
                len(with_input), "; batch %d without input" % EXTRA_BATCH_ID if extra else ""))
        if mode == "empty":
            checks.put("R2", "INCONCLUSIVE", EMPTY_NOTE)
        else:
            ids = sorted(per_batch)
            rows = [per_batch[i] for i in ids]
            dup_keys = [k for k, n in Counter((r[0], r[1], r[2], r[3]) for r in a1).items() if n > 1]
            reasons = []
            if (ids, rows) != EXPECTED_R2 or dup_keys:
                reasons.append("update log batches=%s rows=%s%s" % (ids, rows, " duplicate keys=%d" % len(dup_keys)
                                                                    if dup_keys else ""))
            checks.first("R2", reasons, "%d rows" % len(a1))
        s1 = []
        if fields(a2_df.schema) != HOURLY_SCHEMA:
            s1.append("hourly_status_counts %s" % a2_df.schema.simpleString())
        if fields(a4_df.schema) != REPORT_SCHEMA:
            s1.append("late_drop_report %s" % a4_df.schema.simpleString())
        checks.first("S1", s1)
        want_h = EXPECTED_HOURLY[exp_mode]
        missing = Counter(want_h) - Counter(a2)
        extra_h = Counter(a2) - Counter(want_h)
        checks.first("B1", ["hourly missing=%d extra=%d" % (sum(missing.values()), sum(extra_h.values()))]
                     if missing or extra_h else [], "%d rows, total %d" % (len(a2), sum(r[3] for r in a2)))
        spark_dropped = sum(f[3] for f in facts)
        reasons = []
        if a3_facts != EXPECTED_RECOMPUTE[exp_mode]:
            reasons.append("recompute lines=%d events=%d rows=%d total=%d expected %s" % (
                a3_facts + (EXPECTED_RECOMPUTE[exp_mode],)))
        nc = sum(r[5] for r in a4)
        if a4 != EXPECTED_REPORT[exp_mode] or (mode != "empty" and nc != spark_dropped):
            reasons.append("report rows=%d not_counted=%d spark_dropped=%d" % (len(a4), nc, spark_dropped))
        checks.first("B2", reasons, "report %d rows, not counted %d = Spark's dropped %d" % (len(a4), nc,
                                                                                          spark_dropped))
        counted = sum(r[3] for r in a2)
        negative = sum(1 for r in a4 if r[5] < 0)
        if counted + nc != a3_events or negative:
            checks.put("B3", "FAIL", "counted=%d reported=%d events=%d negative_rows=%d" % (counted, nc, a3_events,
                                                                                         negative))
        else:
            checks.put("B3", "PASS", "%d counted + %d reported = %d events" % (counted, nc, a3_events))
        if mode == "empty":
            checks.put("C1", "INCONCLUSIVE", EMPTY_NOTE)
        else:
            reasons = []
            if cc["offsets"] != cc["commits"] or cc["offsets"] not in ([0, 1, 2, 3, 4, 5], [0, 1, 2, 3, 4, 5, 6]):
                reasons.append("offsets=%s commits=%s expected [0 ... 5] or [0 ... 6]" % (cc["offsets"],
                                                                                         cc["commits"]))
            if cc["paths"] != EXPECTED_SOURCES:
                reasons.append("paths=%d expected %d" % (cc["paths"], EXPECTED_SOURCES))
            stray = sorted(set(source_basenames(ck)) - set(os.path.basename(p) for p in outbox))
            if stray:
                reasons.append("paths=%s not dropped" % stray)
            if st != STATE_OPERATORS:
                reasons.append("state=%s expected %s" % (st, STATE_OPERATORS))
            checks.first("C1", reasons)

        # S8 plan and records ------------------------------------------------------------------------------
        if mode == "empty":
            checks.put("U1", "INCONCLUSIVE", EMPTY_NOTE)
        elif not plan.strip() or "No physical plan" in plan:
            checks.put("U1", "INCONCLUSIVE", "no plan captured")
        else:
            miss = [n for n in PLAN_NAMES if n not in plan]
            dedup = next((w for w in plan.replace("(", " ").split() if "Deduplicate" in w), "Deduplicate")
            checks.first("U1", ["missing=%s" % miss] if miss else [],
                         "EventTimeWatermark, %s, StateStoreRestore, StateStoreSave" % dedup)
        for p in progress:
            if "batchId" not in p:
                continue
            et_ = p.get("eventTime") or {}
            ops = p.get("stateOperators") or []
            print("RECORDED batch=%s triggerExecution=%sms processedRowsPerSecond=%s eventTime min=%s max=%s avg=%s "
                  "operators=%s" % (p["batchId"], (p.get("durationMs") or {}).get("triggerExecution"),
                                    p.get("processedRowsPerSecond"), et_.get("min"), et_.get("max"), et_.get("avg"),
                                    [{k: o.get(k) for k in ("operatorName", "numRowsTotal", "numRowsUpdated",
                                                            "numRowsDroppedByWatermark", "memoryUsedBytes")}
                                     for o in ops]))
        print("PROGRESS JSON Q-H: %s" % json.dumps(progress, sort_keys=True, default=str))
        print("PLAN Q-H:")
        for line in plan.splitlines():
            print("  | " + line)
        checks.put("U2", "RECORDED", "durations, rates, event-time statistics and state rows and memory, not judged")

        # S9 summary and exit --------------------------------------------------------------------------
        print("SUMMARY " + " ".join("%s=%s" % (c, checks.status(c)) for c in CHECK_ORDER))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) in ("INCONCLUSIVE", "SKIPPED")]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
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
        if pause:
            print("UI open at %s - press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
        return code
    finally:
        for q_ in list(active):
            try:
                q_.stop()
            except Exception:
                pass
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
