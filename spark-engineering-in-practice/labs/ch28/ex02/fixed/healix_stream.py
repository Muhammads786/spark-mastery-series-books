"""Chapter 28 application: stream the status events, stop, restart, and prove each file was read once.

b1-hx-ch28-ex02 fixed application (spec v1): C runs in complete mode again (the reference
fix), so each foreachBatch call receives every appointment seen so far. Module: the reference labs/ch28/streaming.py, unchanged. Run from the
workspace root:
    python labs/ch28/ex02/fixed/healix_stream.py [--empty | --mutation] [--pause]
Writes only under output/ch28/<mode>/ (deleted and rewritten every run, AMB-HX-157).
Exit 0 OK (mutation: the planted bad line found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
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
STREAM_MODULE = "streaming"
STREAM_DIR = os.path.join("labs", "ch28")
OUT_BASE = os.path.join("output", "ch28")
D = os.path.join("data", "healix", "ch28")
EV = lambda n: os.path.join(D, "events-%02d.json" % n)  # noqa: E731
MUTATION_FILE = os.path.join(D, "events-03-mutation.json")
EMPTY_FILE = os.path.join(D, "events-empty.json")
# The outbox files per mode and per run (Section 28.3).
RUNS = {"normal": ([EV(1), EV(2), EV(3)], [EV(4), EV(5)]),
        "empty": ([EMPTY_FILE], []),
        "mutation": ([EV(1), EV(2), MUTATION_FILE], [EV(4), EV(5)])}
LINES_PER_FILE = {"normal": 50, "empty": 0, "mutation": 50}
PLANTED = ("events-03-mutation.json", 17, ["facilty_code"], ["facility_code"])
NAMES = ("EVENT_SCHEMA", "EVENT_KEYS", "check_lines", "drop_file", "event_stream", "current_status",
         "status_counts", "write_current", "checkpoint_census", "batch_facts")
SHUFFLE_PARTITIONS = 4
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4",
               "spark.sql.streaming.schemaInference": "false"}
# Expected per-batch facts (Section 28.3): (ids, input rows, C's state rows).
EXPECTED_R1 = ([0, 1, 2], [50, 50, 50], [50, 86, 100])
EXPECTED_R2 = ([3, 4], [50, 50], [100, 100])
# Landing totals: (rows, distinct event_id, sum source_sequence) after run 1 / run 2.
EXPECTED_LANDING = {"normal": ((150, 150, 42011325), (250, 250, 70031375)), "empty": ((0, 0, 0), (0, 0, 0))}
EXPECTED_CURRENT_ROWS = {"normal": (100, 100), "empty": (0, 0)}


def _table(rows):
    return sorted(rows)


COUNTS_RUN1 = _table([
    ("HX-BLK", "attended", 3), ("HX-BLK", "booked", 19), ("HX-BLK", "did_not_attend", 1), ("HX-BLK", "rescheduled", 10),
    ("HX-CBD", "attended", 3), ("HX-CBD", "booked", 19), ("HX-CBD", "cancelled", 1), ("HX-CBD", "did_not_attend", 1),
    ("HX-CBD", "rescheduled", 10),
    ("HX-PAR", "attended", 2), ("HX-PAR", "booked", 19), ("HX-PAR", "cancelled", 1), ("HX-PAR", "did_not_attend", 1),
    ("HX-PAR", "rescheduled", 10)])
COUNTS_RUN2 = _table([
    ("HX-BLK", "attended", 20), ("HX-BLK", "cancelled", 6), ("HX-BLK", "did_not_attend", 7),
    ("HX-CBD", "attended", 21), ("HX-CBD", "cancelled", 7), ("HX-CBD", "did_not_attend", 6),
    ("HX-PAR", "attended", 19), ("HX-PAR", "cancelled", 7), ("HX-PAR", "did_not_attend", 7)])
EXPECTED_COUNTS = {"normal": (COUNTS_RUN1, COUNTS_RUN2), "empty": ([], [])}
EXPECTED_CENSUS_1 = {"ids": [0, 1, 2], "paths": 3}
EXPECTED_CENSUS_2 = {"ids": [0, 1, 2, 3, 4], "paths": 5}
STATE_PARTITIONS = [0, 1, 2, 3]
COUNTS_SCHEMA = "struct<facility_code:string,status:string,appointments:bigint>"
CURRENT_SCHEMA = ("struct<appointment_id:string,facility_code:string,status:string,event_time_utc:timestamp,"
                  "source_sequence:bigint>")
# The label register (Section 28.4.2).
LABELS = (("Q-L1", "L, run 1"), ("Q-C1", "C, run 1"), ("A1", "batch recompute of run 1's files"),
          ("A2-A4", "landing, counts and current after run 1"), ("Q-L2", "L, run 2 (restarted)"),
          ("Q-C2", "C, run 2 (restarted)"), ("A5", "batch recompute of all files"),
          ("A6-A8", "landing, counts and current after run 2"))
CHECK_ORDER = ("G0", "G1", "V0", "R1", "S1", "B1", "C1", "R2", "B2", "B3", "C2", "U1", "U2")
BUSINESS = ("G1", "B1", "B2", "B3")
STREAM = ("R1", "C1", "R2", "C2", "U1")
EMPTY_NOTE = "empty mode: a file with no rows is not evidence of a micro-batch"
USAGE = "usage: healix_stream.py [--empty | --mutation] [--pause]"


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
    """Sort key for rows that may hold a null clinic (3d): None sorts last, never compared with a string."""
    return tuple((v is None, "" if v is None else v) for v in row)


def int_names(d):
    if not os.path.isdir(d):
        return []
    return sorted(int(n) for n in os.listdir(d) if n.isdigit() and os.path.isfile(os.path.join(d, n)))


def part_sizes(root):
    out = []
    for path, _dirs, files in os.walk(root):
        if "_spark_metadata" in path:
            continue
        out.extend(os.path.getsize(os.path.join(path, f)) for f in files
                   if f.startswith("part-") and f.endswith(".parquet"))
    return sorted(out)


def source_basenames(checkpoint):
    """The basenames of the paths in the file source's log (for 'each a file dropped')."""
    d = os.path.join(checkpoint, "sources", "0")
    names = []
    for n in int_names(d):
        with open(os.path.join(d, str(n)), encoding="utf-8") as fh:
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
    run1_files, run2_files = RUNS[mode]
    outbox = run1_files + run2_files

    # S2 imports (before Spark starts) ------------------------------------------------------
    where = os.path.abspath(STREAM_DIR)
    if where not in sys.path:
        sys.path.insert(1, where)
    try:
        sm = importlib.import_module(STREAM_MODULE)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (STREAM_MODULE, exc.__class__.__name__))
        return 1
    for name in NAMES:
        if not hasattr(sm, name):
            sys.stderr.write("IMPORT FAILED: %s.%s\n" % (STREAM_MODULE, name))
            return 1
    EVENT_SCHEMA, EVENT_KEYS, check_lines, drop_file = sm.EVENT_SCHEMA, sm.EVENT_KEYS, sm.check_lines, sm.drop_file
    event_stream, current_status, status_counts = sm.event_stream, sm.current_status, sm.status_counts
    write_current, checkpoint_census, batch_facts = sm.write_current, sm.checkpoint_census, sm.batch_facts
    _ = EVENT_KEYS  # imported as part of the module's ten names; check_lines uses it

    # S3 the contract, without Spark, and the output directory -----------------------------------
    checks = Checks()
    g0, bad, ids, n_lines = [], [], Counter(), 0
    for p in outbox:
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
            text = fh.read()
        lines = text.splitlines()
        n_lines += len(lines)
        if len(lines) != LINES_PER_FILE[mode]:
            g0.append("%s lines=%d expected %d" % (name, len(lines), LINES_PER_FILE[mode]))
        for ln, line in enumerate(lines, 1):
            ids[json.loads(line).get("event_id")] += 1
        bad.extend((name, ln, unk, mis) for ln, unk, mis in bad_here)
    print("OUTBOX %d files; %d lines; %d bad lines" % (len(outbox), n_lines, len(bad)))
    if g0:
        checks.put("G0", "FAIL", g0[0])
        print("STOPPED BEFORE THE STREAM: G0")
        print("VERIFY FAILED: G0")
        return 1
    checks.put("G0", "PASS")
    for name, ln, unk, mis in bad:
        print("BAD LINE %s:%d unknown=[%s] missing=[%s]" % (name, ln, ", ".join(unk), ", ".join(mis)))
    dup = sorted(k for k, n in ids.items() if n > 1)
    if mode == "mutation":
        found = [(n, ln, list(u), list(m)) for n, ln, u, m in bad]
        if found == [PLANTED] and not dup:
            checks.put("G1", "PASS", "planted bad line found: %s line %d" % (PLANTED[0], PLANTED[1]))
            print("STOPPED BEFORE THE STREAM: G1")
            print("MUTATION OK")
            return 0
        checks.put("G1", "FAIL", "expected exactly the planted bad line %s:%d; found %d bad lines, %d duplicate ids"
                   % (PLANTED[0], PLANTED[1], len(bad), len(dup)))
        print("STOPPED BEFORE THE STREAM: G1")
        print("VERIFY FAILED: G1")
        return 1
    if bad or dup:
        if bad:
            name, ln, unk, mis = bad[0]
            checks.put("G1", "FAIL", "%s:%d unknown=[%s] missing=[%s]" % (name, ln, ", ".join(unk), ", ".join(mis)))
        else:
            checks.put("G1", "FAIL", "duplicate event_id %s" % dup[0])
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
    landing, current_dir, counts_dir = (os.path.join(resolved, n) for n in ("landing", "current", "counts"))
    ck_landing = os.path.join(resolved, "checkpoints", "landing")
    ck_current = os.path.join(resolved, "checkpoints", "current")

    # S4 session and V0 -------------------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch28-%s" % mode)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.sql.streaming.schemaInference", "false")
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    active = []
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.master": sc.master,
                    "spark.sql.session.timeZone": conf("spark.sql.session.timeZone"),
                    "spark.sql.adaptive.enabled": conf("spark.sql.adaptive.enabled"),
                    "spark.sql.shuffle.partitions": conf("spark.sql.shuffle.partitions"),
                    "spark.sql.streaming.schemaInference": conf("spark.sql.streaming.schemaInference")}
        print("PySpark %s (Spark %s), master %s, mode %s" % (pyspark.__version__, spark.version, sc.master, mode))
        print("uiWebUrl %s" % sc.uiWebUrl)
        for k, v in settings.items():
            print("  %-40s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        checks.first("V0", v0)
        if v0:
            print("VERIFY FAILED: V0")
            return 1
        ui_url = sc.uiWebUrl
        progress, plans = {}, {}
        clock = [time.time() - 600]

        def drop(files, run):
            for p in files:
                clock[0] += 10
                drop_file(p, incoming, clock[0])
            print("RUN %d: dropped %s" % (run, ", ".join(os.path.basename(p) for p in files) or "nothing"))
            sys.stdout.flush()

        def start_landing(label):
            sc.setJobGroup("ch28-%s" % label, "%s %s" % (label, dict(LABELS)[label]))
            q = (event_stream(spark, incoming).writeStream.queryName("landing").format("parquet")
                 .outputMode("append").option("checkpointLocation", ck_landing)
                 .trigger(availableNow=True).start(landing))
            return q

        def start_current(label):
            sc.setJobGroup("ch28-%s" % label, "%s %s" % (label, dict(LABELS)[label]))
            q = (current_status(event_stream(spark, incoming)).writeStream.queryName("current")
                 .outputMode("complete").foreachBatch(write_current(resolved))
                 .option("checkpointLocation", ck_current).trigger(availableNow=True).start())
            return q

        def run_query(label, starter, capture_plan=False):
            q = starter(label)
            active.append(q)
            q.awaitTermination()
            progress[label] = list(q.recentProgress)
            if capture_plan:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    q.explain()
                plans[label] = buf.getvalue()
            active.remove(q)
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)
            facts = None
            try:
                facts = batch_facts(progress[label])
            except ValueError as exc:
                print("BATCH %s facts unreadable: %s" % (label, exc))
            for bid, n_in, n_state in facts or []:
                print("BATCH %s id=%s input=%s%s" % ("landing" if label.startswith("Q-L") else "current", bid, n_in,
                                                     "" if label.startswith("Q-L") else " state=%s" % n_state))
            return facts

        def read_dir(path, schema=None):
            if not os.path.isdir(path):
                return None
            r = spark.read
            if schema is not None:
                r = r.schema(schema)
            return r.parquet(path)

        def recompute(files):
            ev = (spark.read.schema(EVENT_SCHEMA).option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
                  .json([os.path.join(incoming, os.path.basename(p)) for p in files]))
            cur = current_status(ev)
            return ([tuple(r) for r in cur.collect()],
                    sorted(((r["facility_code"], r["status"], r["appointments"]) for r in status_counts(cur).collect()),
                           key=row_key))

        def after_run(run, label_a, files):
            lab = "A1" if run == 1 else "A5"
            sc.setJobGroup("ch28-%s" % lab, "%s %s" % (lab, dict(LABELS)[lab]))
            cur_batch, a_counts = recompute(files)
            lab = "A2-A4" if run == 1 else "A6-A8"
            sc.setJobGroup("ch28-%s" % lab, "%s %s" % (lab, dict(LABELS)[lab]))
            schemas = {}
            ld = read_dir(landing, EVENT_SCHEMA)
            if ld is None:
                land = (0, 0, 0)
            else:
                row = ld.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("event_id").alias("d"),
                             F.sum("source_sequence").alias("s")).collect()[0]
                land = (row["n"], row["d"], row["s"] or 0)
                schemas["landing"] = ld.schema
            cd = read_dir(counts_dir)
            counts = [] if cd is None else sorted(((r["facility_code"], r["status"], r["appointments"])
                                                   for r in cd.collect()), key=row_key)
            if cd is not None:
                schemas["counts"] = cd.schema
            cu = read_dir(current_dir)
            current = [] if cu is None else [tuple(r) for r in cu.collect()]
            if cu is not None:
                schemas["current"] = cu.schema
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)
            print("LANDING %d rows, %d distinct event ids, seq_sum %d" % land)
            print("COUNTS %d rows, total %d" % (len(counts), sum(c[2] for c in counts)))
            print("CURRENT %d rows" % len(current))
            print("BATCH RECOMPUTE %d rows, total %d" % (len(a_counts), sum(c[2] for c in a_counts)))
            return land, counts, current, a_counts, cur_batch, schemas

        def census_lines():
            cl, cc = checkpoint_census(ck_landing), checkpoint_census(ck_current)
            sink = int_names(os.path.join(landing, "_spark_metadata"))
            for name, c in (("landing", cl), ("current", cc)):
                print("CHECKPOINT %s offsets=%s commits=%s sources=%s paths=%d state=%s" % (
                    name, c["offsets"], c["commits"], c["sources"], c["paths"],
                    "-" if c["state"] is None else len(c["state"])))
            print("SINK LOG landing %s" % sink)
            return cl, cc, sink

        def judge_batches(cid, want, facts_l, facts_c):
            if mode == "empty":
                checks.put(cid, "INCONCLUSIVE", EMPTY_NOTE)
                return
            if not facts_l or not facts_c:
                checks.put(cid, "INCONCLUSIVE", "no progress entries with a batch ID (%s)" % (
                    "Q-L" if not facts_l else "Q-C"))
                return
            reasons = []
            for label, facts in (("landing", facts_l), ("current", facts_c)):
                got = ([f[0] for f in facts], [f[1] for f in facts], [f[2] for f in facts])
                if label == "current" and any(s is None for s in got[2]):
                    checks.put(cid, "INCONCLUSIVE", "current: a progress entry has no state operator")
                    return
                if got[0] != want[0] or got[1] != want[1] or (label == "current" and got[2] != want[2]):
                    reasons.append("%s ids=%s input=%s state=%s" % (label, got[0], got[1],
                                                                    got[2] if label == "current" else "-"))
            checks.first(cid, reasons)

        def judge_census(cid, want, cl, cc, sink, dropped):
            if mode == "empty":
                checks.put(cid, "INCONCLUSIVE", EMPTY_NOTE)
                return
            reasons = []
            names = set(os.path.basename(p) for p in dropped)
            for ck, c, path in (("landing", cl, ck_landing), ("current", cc, ck_current)):
                for what in ("offsets", "commits", "sources"):
                    if c[what] != want["ids"]:
                        reasons.append("%s %s=%s expected %s" % (ck, what, c[what], want["ids"]))
                if c["paths"] != want["paths"]:
                    reasons.append("%s paths=%d expected %d" % (ck, c["paths"], want["paths"]))
                stray = sorted(set(source_basenames(path)) - names)
                if stray:
                    reasons.append("%s paths=%s not dropped" % (ck, stray))
            if cl["state"] is not None:
                reasons.append("landing state=%s expected none" % cl["state"])
            if cc["state"] != STATE_PARTITIONS:
                reasons.append("current state=%s expected %s" % (cc["state"], STATE_PARTITIONS))
            if sink != want["ids"]:
                reasons.append("landing sink log=%s expected %s" % (sink, want["ids"]))
            checks.first(cid, reasons)

        s1_reasons = []

        def judge_schemas(schemas):
            want_fields = sorted((f.name, f.dataType.simpleString()) for f in EVENT_SCHEMA.fields)
            if "landing" in schemas:
                got = sorted((f.name, f.dataType.simpleString()) for f in schemas["landing"].fields)
                if got != want_fields:
                    s1_reasons.append("landing %s" % schemas["landing"].simpleString())
            for what, want in (("counts", COUNTS_SCHEMA), ("current", CURRENT_SCHEMA)):
                if what in schemas and schemas[what].simpleString() != want:
                    s1_reasons.append("%s %s" % (what, schemas[what].simpleString()))

        def judge_answer(cid, run, land, counts, current, a_counts):
            exp_mode = "empty" if mode == "empty" else "normal"
            reasons = []
            want_land = EXPECTED_LANDING[exp_mode][run - 1]
            for what, g, w in zip(("rows", "distinct", "seq_sum"), land, want_land):
                if g != w:
                    reasons.append("landing %s=%s expected %s" % (what, g, w))
            want_counts = EXPECTED_COUNTS[exp_mode][run - 1]
            if counts != want_counts:
                reasons.append("counts rows=%d total=%d expected rows=%d total=%d (table differs)" % (
                    len(counts), sum(c[2] for c in counts), len(want_counts), sum(c[2] for c in want_counts)))
            if a_counts != want_counts:
                reasons.append("recompute rows=%d total=%d expected rows=%d total=%d (table differs)" % (
                    len(a_counts), sum(c[2] for c in a_counts), len(want_counts), sum(c[2] for c in want_counts)))
            if counts != a_counts:
                reasons.append("counts differs from the batch recompute")
            want_cur = EXPECTED_CURRENT_ROWS[exp_mode][run - 1]
            if len(current) != want_cur or len(set(r[0] for r in current)) != want_cur:
                reasons.append("current rows=%d distinct=%d expected %d" % (
                    len(current), len(set(r[0] for r in current)), want_cur))
            checks.first(cid, reasons)

        # S5 run 1 ---------------------------------------------------------------------------------
        drop(run1_files, 1)
        f_l1 = run_query("Q-L1", start_landing, capture_plan=True)
        f_c1 = run_query("Q-C1", start_current, capture_plan=True)
        # S6 checks after run 1 ----------------------------------------------------------------------
        land1, counts1, current1, a1, _cb1, sch1 = after_run(1, "A1", run1_files)
        cl1, cc1, sink1 = census_lines()
        judge_batches("R1", EXPECTED_R1, f_l1, f_c1)
        judge_schemas(sch1)
        checks.first("S1", list(s1_reasons))
        judge_answer("B1", 1, land1, counts1, current1, a1)
        judge_census("C1", EXPECTED_CENSUS_1, cl1, cc1, sink1, run1_files)

        # S7 run 2 (the restart) -----------------------------------------------------------------------
        drop(run2_files, 2)
        f_l2 = run_query("Q-L2", start_landing)
        f_c2 = run_query("Q-C2", start_current)
        # S8 checks after run 2 ----------------------------------------------------------------------
        land2, counts2, current2, a5, cur_batch, sch2 = after_run(2, "A5", outbox)
        cl2, cc2, sink2 = census_lines()
        judge_batches("R2", EXPECTED_R2, f_l2, f_c2)
        judge_answer("B2", 2, land2, counts2, current2, a5)
        missing = Counter(cur_batch) - Counter(current2)
        extra = Counter(current2) - Counter(cur_batch)
        want_cur = EXPECTED_CURRENT_ROWS["empty" if mode == "empty" else "normal"][1]
        if missing or extra:
            checks.put("B3", "FAIL", "current missing=%d extra=%d" % (sum(missing.values()), sum(extra.values())))
        elif len(cur_batch) != want_cur:
            checks.put("B3", "FAIL", "current rows=%d expected %d" % (len(cur_batch), want_cur))
        else:
            checks.put("B3", "PASS", "%d rows equal the batch current_status()" % len(cur_batch))
        judge_census("C2", EXPECTED_CENSUS_2, cl2, cc2, sink2, outbox)
        judge_schemas(sch2)
        if s1_reasons and checks.status("S1") == "PASS":
            checks.put("S1", "FAIL", s1_reasons[0])

        # S9 plans and records ---------------------------------------------------------------------------
        if mode == "empty":
            checks.put("U1", "INCONCLUSIVE", EMPTY_NOTE)
        else:
            reasons, missing_plan = [], []
            for label, want in (("Q-C1", True), ("Q-L1", False)):
                text = plans.get(label, "")
                if not text.strip() or "No physical plan" in text:
                    missing_plan.append(label)
                    continue
                restore, save = "StateStoreRestore" in text, "StateStoreSave" in text
                if restore != want or save != want:
                    reasons.append("%s restore=%s save=%s" % (label, "yes" if restore else "no",
                                                              "yes" if save else "no"))
            if missing_plan:
                checks.put("U1", "INCONCLUSIVE", "no plan captured for %s" % ", ".join(missing_plan))
            else:
                checks.first("U1", reasons, "Q-C1 StateStoreRestore and StateStoreSave; Q-L1 neither")
        for label in ("Q-L1", "Q-C1", "Q-L2", "Q-C2"):
            for p in progress.get(label, []):
                if "batchId" not in p:
                    continue
                ops = p.get("stateOperators") or [{}]
                print("RECORDED %s batch=%s triggerExecution=%sms processedRowsPerSecond=%s stateMemoryBytes=%s "
                      "stateRowsUpdated=%s" % (label, p["batchId"], (p.get("durationMs") or {}).get("triggerExecution"),
                                               p.get("processedRowsPerSecond"), ops[0].get("memoryUsedBytes", "-"),
                                               ops[0].get("numRowsUpdated", "-")))
        print("RECORDED landing part-file bytes %s" % part_sizes(landing))
        for label in ("Q-L1", "Q-C1", "Q-L2", "Q-C2"):
            print("PROGRESS JSON %s: %s" % (label, json.dumps(progress.get(label, []), sort_keys=True, default=str)))
        for label in ("Q-L1", "Q-C1"):
            print("PLAN %s:" % label)
            for line in plans.get(label, "").splitlines():
                print("  | " + line)
        checks.put("U2", "RECORDED", "durations, rates, state memory, updated state rows and file sizes, not judged")

        # S10 summary and exit ---------------------------------------------------------------------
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
        for q in list(active):
            try:
                q.stop()
            except Exception:
                pass
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
