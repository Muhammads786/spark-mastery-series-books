"""Healix Chapter 20: run it again, and nothing changes that should not.

Exercise b1-hx-ch20-ex01 (spec v3), chapter Draft v2 Section 20.4.2 (S1-S8).
Wave 2 session S05 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module
labs/ch20/apply.py after the arguments are read:
    python labs/ch20/healix_apply.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (G0, V0, an import failure, an unreadable input,
an output directory that is not clean in mutation mode), 2 usage (before Spark starts),
3 INCONCLUSIVE. Counts and checksums are compared as integers, timestamps as instants (unix_seconds
computed in Spark), strings exactly. Part-file names, counts, byte sizes, durations and job counts are
recorded, never asserted; no speed claim. This application writes only under output/ch20/ and is
meant to be run more than once in the same mode.
"""
import glob
import os
import re
import sys

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch20-apply"
DATA = os.path.join("data", "healix", "ch20")
BASELINE = os.path.join(DATA, "baseline.csv")
BATCHES = {  # mode -> [(batch_id, extract file)], applied in this order
    "normal": [("2026-03-06", "delta-2026-03-06.csv"), ("2026-03-07", "delta-2026-03-07.csv"),
               ("2026-03-08", "delta-2026-03-08.csv")],
    "empty": [("2026-03-06", "delta-empty.csv")],
    "mutation": [("2026-03-06", "delta-2026-03-06.csv"), ("2026-03-07", "delta-2026-03-07-mutation.csv"),
                 ("2026-03-08", "delta-2026-03-08.csv")],
}
OUTPUT_ROOT = os.path.join("output", "ch20", "starter")  # ex02: the starter writes here
BASELINE_ROWS, BASELINE_CHECKSUM = 500, 1026322772111
EXPECTED_OUTCOMES = {  # mode -> {batch: (inserted, updated, unchanged, stale, conflict)}; no other batch classified
    "normal": {"2026-03-06": (25, 12, 3, 0, 0), "2026-03-07": (25, 12, 3, 0, 0), "2026-03-08": (25, 12, 3, 0, 0)},
    "empty": {"2026-03-06": (0, 0, 0, 0, 0)},
    "mutation": {"2026-03-06": (25, 12, 3, 0, 0), "2026-03-07": (25, 12, 2, 0, 1)},
}
EXPECTED_CHECKSUM = {  # mode -> {written batch: state checksum}
    "normal": {"2026-03-06": 1084320155917, "2026-03-07": 1140400487034, "2026-03-08": 1193520414864},
    "empty": {"2026-03-06": BASELINE_CHECKSUM},
    "mutation": {"2026-03-06": 1084320155917},
}
EXPECTED_LOG = {"normal": ["2026-03-06", "2026-03-07", "2026-03-08"], "empty": ["2026-03-06"],
                "mutation": ["2026-03-06"]}
MUTATION_REFUSED, MUTATION_CONFLICT = "2026-03-07", ["A20-0079"]
REPLAY = {"2026-03-06": (0, 0, 38, 2, 0), "2026-03-07": (0, 0, 38, 2, 0), "2026-03-08": (0, 0, 40, 0, 0)}
NAMED_BATCHES = ("2026-03-06", "2026-03-07", "2026-03-08")
NAMED = {  # appointment_id -> the booking as it stands after each batch (None = absent)
    "A20-0001": ("A20-0001,P20-0008,HX-BLK,2026-03-02T09:15:00Z,booked,100001,2026-03-05T14:00:00Z",) * 3,
    "A20-0003": ("A20-0003,P20-0022,HX-PAR,2026-03-04T11:45:00Z,booked,100003,2026-03-05T14:00:00Z",) * 3,
    "A20-0030": ("A20-0030,P20-0211,HX-PAR,2026-03-06T11:30:00Z,did_not_attend,200112,2026-03-06T14:00:00Z",) * 3,
    "A20-0079": ("A20-0079,P20-0254,HX-BLK,2026-03-05T15:45:00Z,did_not_attend,200101,2026-03-06T14:00:00Z",) * 3,
    "A20-0501": ("A20-0501,P20-0208,HX-PAR,2026-03-09T14:15:00Z,booked,200001,2026-03-06T14:00:00Z",
                 "A20-0501,P20-0208,HX-PAR,2026-03-16T14:15:00Z,rescheduled,300111,2026-03-07T14:00:00Z",
                 "A20-0501,P20-0208,HX-PAR,2026-03-16T14:15:00Z,rescheduled,300111,2026-03-07T14:00:00Z"),
    "A20-0526": (None,
                 "A20-0526,P20-0083,HX-BLK,2026-03-09T12:30:00Z,booked,300001,2026-03-07T14:00:00Z",
                 "A20-0526,P20-0083,HX-BLK,2026-03-09T12:30:00Z,cancelled,400111,2026-03-08T14:00:00Z"),
    "A20-0575": (None, None, "A20-0575,P20-0126,HX-CBD,2026-03-13T16:45:00Z,booked,400025,2026-03-08T14:00:00Z"),
}
NAMED_SECONDS = {"A20-0001": (1772442900, 1772719200)}  # unix_seconds(scheduled_start_utc), (extracted_at_utc)
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
STATUS_COLS = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
PROFILE = {"HX-BLK": (3, 163, 21, 3, 2), "HX-CBD": (3, 165, 18, 2, 4), "HX-PAR": (3, 165, 16, 3, 4)}
EXPECTED_STATE = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
                  "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
EXPECTED_LOG_SCHEMA = ("struct<batch_id:string,rows_in:bigint,inserted:bigint,updated:bigint,unchanged:bigint,"
                       "stale:bigint,conflict:bigint,state_rows:bigint,state_checksum:bigint>")
LABELS = [  # (label, slug, what, per batch)
    ("I1", "define-reads", "define the reads", False),
    ("A1", "baseline", "baseline: count, distinct keys, checksum", False),
    ("P1", "plan", "classify; next state; cache; schemas", True),
    ("A2", "extract", "the extract's count, distinct and null keys", True),
    ("A3", "outcomes", "outcome counts (and the conflict ids when there are any)", True),
    ("A4", "state", "the next state's count, distinct keys, checksum", True),
    ("A5", "compare-previous", "compare with the previous run's state, both ways", True),
    ("A6", "write-state", "write the state (overwrite)", True),
    ("A7", "write-log", "write the log row (overwrite, partitionBy batch_id)", True),
    ("A8", "read-back", "read the state back; compare both ways", True),
    ("A9", "read-log", "read the log back", False),
    ("A10", "replay", "replay the three extracts; nothing written", False),
    ("A11", "named-profile", "named bookings; final profile", False),
]
SLUG = {lab: slug for lab, slug, _, _ in LABELS}
WHAT = {lab: what for lab, _, what, _ in LABELS}
PER_BATCH = {lab for lab, _, _, per in LABELS if per}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10", "A11")
CHECK_ORDER = ["G0", "V0", "B1", "S1", "B2", "K2", "Q1", "R1", "K1", "R4", "C1", "G1", "I2", "F1", "R2", "S3", "R3",
               "L1", "S2", "I1", "J1", "W1", "E1", "M1", "X1", "X3"]
USAGE = "usage: healix_apply.py [--empty | --mutation] [--pause]"


def group_id(label, batch=None):
    if batch is None:
        return "ch20-%s-%s" % (label, SLUG[label])
    return "ch20-%s-%s-%s" % (label, batch, SLUG[label])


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


# S3 Input counts without Spark ----------------------------------------------------
def count_records(path):
    """The number of newline-terminated lines after the header, without Spark."""
    with open(path, "rb") as fh:
        return max(fh.read().count(b"\n") - 1, 0)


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


def outcome_text(counts, outcomes):
    return " ".join("%s=%d" % (o, counts[o]) for o in outcomes)


def write_state(df, path):
    """A6: the state, one directory per batch, replaced on a rerun."""
    df.coalesce(1).write.mode("overwrite").parquet(path)


def write_log_row(log_row, log_dir, options):
    """A7: one night's row; the save mode and options are the module's (Section 20.5.7)."""
    log_row.coalesce(1).write.mode("overwrite").options(**options).partitionBy("batch_id").parquet(log_dir)


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): this chapter's module -----------------------
    where = os.path.abspath("labs/ch20")
    if where not in sys.path:
        sys.path.insert(1, where)
    try:
        from apply_colleague import (FIELDS, HEADER, LOG_COLUMNS, LOG_SCHEMA, LOG_WRITE_OPTIONS, OUTCOMES, READER_OPTIONS,
                           STATE_SCHEMA, check_header, checksum, classify, gate, next_state, read_extract)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 headers (G0) and input counts, without Spark ---------------------------------
    batches = BATCHES[mode]
    out_dir = os.path.join(OUTPUT_ROOT, mode)
    state_dir = lambda b: os.path.join(out_dir, "state", "as-of-%s" % b)  # noqa: E731
    log_dir = os.path.join(out_dir, "batch_log")
    files = [("baseline", BASELINE)] + [(b, os.path.join(DATA, f)) for b, f in batches]
    checks = Checks()
    n_lines = {}
    try:
        for name, path in files:
            g0 = check_header(path)
            if g0 is not None:
                print("G0 FAIL: %s" % g0)
                print("VERIFY FAILED: G0")
                return 1
            n_lines[name] = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "%d headers are the agreed %d columns" % (len(files), len(FIELDS)))
    print("INPUT %s (counted without Spark); headers OK" % "; ".join("%s %d" % (n, n_lines[n]) for n, _ in files))
    if mode == "mutation":
        for b in ("2026-03-07", "2026-03-08"):
            if os.path.exists(state_dir(b)):
                print("OUTPUT NOT CLEAN: %s exists" % state_dir(b))
                return 1
    print("schema (apply.py): %s" % STATE_SCHEMA)
    print("reader options (apply.py): %s" % ", ".join("%s=%s" % kv for kv in sorted(READER_OPTIONS.items())))
    print("log write options (apply.py): %s" % (", ".join("%s=%s" % kv for kv in sorted(LOG_WRITE_OPTIONS.items()))
                                                or "(none)"))

    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    # S4 Session and settings (the settings block as Chapter 11) -------------------
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    code = 1
    try:
        sc = spark.sparkContext
        ui_url = sc.uiWebUrl
        print("mode: %s" % mode)
        print("baseline: %s" % BASELINE)
        print("batches: %s" % ", ".join("%s from %s" % (b, f) for b, f in batches))
        print("output: %s" % out_dir)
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

        ran, failed = set(), []  # (label, batch) keys; batch None for the run-wide labels
        stopped = None

        def act(label, fn, batch=None):
            """Run one labelled action. On an exception: ACTION FAILED, and no further action."""
            sc.setJobGroup(group_id(label, batch), "%s: %s" % (group_id(label, batch), WHAT[label]))
            ran.add((label, batch))
            try:
                return True, fn()
            except Exception as exc:  # the class is printed; the checks report it
                failed.append((label, batch))
                print("ACTION FAILED %s: %s" % (label, exc.__class__.__name__))
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+(\.[A-Z_]+)*\]", ln)]
                print("action error detail: %s" % ((hits or detail or ["-"])[0][:300]))
                classes = []
                for name in re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)):
                    if name not in classes:
                        classes.append(name)
                print("action error classes: %s" % (", ".join(classes) or "-"))
                state = getattr(exc, "getSqlState", None)
                try:
                    print("action error sqlstate: %s" % (state() if state else "-"))
                except Exception:
                    print("action error sqlstate: -")
                return False, None

        def profile_row(df):
            """count, distinct keys and the checksum of df, in one row (one action)."""
            return df.agg(F.count("*").alias("rows"), F.countDistinct("appointment_id").alias("distinct")) \
                     .crossJoin(checksum(df)).collect()[0]

        a1 = None
        schemas = {}
        rec = {}  # batch -> what was measured, decided and written
        order = []  # batches classified, in order
        a9 = a10 = a11 = None
        backs = {}
        base = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the reads; A1 the baseline ----------------------------------------
            sc.setJobGroup(group_id("I1"), "%s: %s" % (group_id("I1"), WHAT["I1"]))
            ran.add(("I1", None))
            base = read_extract(spark, BASELINE)
            deltas = {b: read_extract(spark, os.path.join(DATA, f)) for b, f in batches}
            schemas["baseline"] = base.schema.simpleString()
            ok, r = act("A1", lambda: profile_row(base))
            if ok:
                a1 = {"rows": r["rows"], "distinct": r["distinct"], "checksum": r["checksum"]}
                print("BASELINE %d rows, %d distinct, checksum %d" % (a1["rows"], a1["distinct"], a1["checksum"]))

            # S6 each batch, in order ---------------------------------------------------------
            current, prev_rows = base, (a1["rows"] if a1 else None)
            for i, (b, _f) in enumerate(batches if ok else []):
                delta = deltas[b]
                r = rec[b] = {"written": False}
                order.append(b)
                sc.setJobGroup(group_id("P1", b), "%s: %s" % (group_id("P1", b), WHAT["P1"]))
                ran.add(("P1", b))
                try:
                    classified = classify(current, delta)
                    nxt = next_state(current, classified)
                    nxt.cache()
                    schemas["extract " + b] = delta.schema.simpleString()
                    schemas["state " + b] = nxt.schema.simpleString()
                except Exception as exc:
                    print("P1 FAILED %s: %s" % (b, exc.__class__.__name__))
                    found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc))
                    print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                    r["p1_error"] = exc.__class__.__name__
                    stopped = "stopped in P1 %s" % b
                    break
                ok, row = act("A2", lambda: delta.agg(
                    F.count("*").alias("rows"), F.countDistinct("appointment_id").alias("distinct"),
                    F.count(F.when(F.col("appointment_id").isNull(), 1)).alias("null_id"),
                    F.count(F.when(F.col("source_sequence").isNull(), 1)).alias("null_sequence")).collect()[0], b)
                if not ok:
                    break
                r["a2"] = row.asDict()

                def outcomes():
                    rows = classified.groupBy("outcome").count().collect()
                    counts = {o: 0 for o in OUTCOMES}  # absent outcomes filled with 0
                    unexpected = []
                    for x in rows:
                        if x["outcome"] in counts:
                            counts[x["outcome"]] = x["count"]
                        else:
                            unexpected.append((x["outcome"], x["count"]))
                    ids = []
                    if counts.get("conflict"):
                        ids = [x["appointment_id"] for x in classified.filter(F.col("outcome") == "conflict")
                               .select("appointment_id").orderBy("appointment_id").collect()]
                    counts["conflict_ids"] = ids
                    return counts, unexpected
                ok, res = act("A3", outcomes, b)
                if not ok:
                    break
                r["counts"], r["unexpected"] = res
                print("BATCH %s in=%d %s" % (b, r["a2"]["rows"], outcome_text(r["counts"], OUTCOMES)))
                for o, n in r["unexpected"]:
                    print("UNEXPECTED OUTCOME %s=%d" % (show(o), n))
                ok, row = act("A4", lambda: profile_row(nxt), b)
                if not ok:
                    break
                r["a4"] = {"rows": row["rows"], "distinct": row["distinct"], "checksum": row["checksum"]}
                r["prev_rows"] = prev_rows
                print("STATE %s rows=%d (%d + %d) distinct=%d checksum=%d"
                      % (b, r["a4"]["rows"], prev_rows, r["counts"]["inserted"], r["a4"]["distinct"],
                         r["a4"]["checksum"]))

                # The gate (no Spark call) --------------------------------------------------------
                r["gate"] = gate(prev_rows, r["a2"], r["counts"], r["a4"])
                if r["gate"]:
                    print("GATE CLOSED %s: %s" % (b, ", ".join(r["gate"])))
                    print("BATCH %s REFUSED; NOTHING WRITTEN" % b)
                    for later, _ in batches[i + 1:]:
                        print("NOT APPLIED %s" % later)
                    break
                print("GATE OPEN %s" % b)

                target = state_dir(b)
                if os.path.exists(target):
                    prev_run = spark.read.parquet(target)
                    ok, r["a5"] = act("A5", lambda: (nxt.exceptAll(prev_run).count(),
                                                     prev_run.exceptAll(nxt).count()), b)
                    if not ok:
                        break
                    if r["a5"] == (0, 0):
                        print("REWRITE as-of-%s identical to the previous run" % b)
                    else:
                        print("REWRITE as-of-%s DIFFERS from the previous run: missing=%d extra=%d"
                              % ((b,) + r["a5"]))
                else:
                    print("FIRST WRITE as-of-%s" % b)
                ok, _ = act("A6", lambda: write_state(nxt, target), b)
                if not ok:
                    break
                r["written"] = True
                r["f1_state"] = (os.path.exists(os.path.join(target, "_SUCCESS")),  # F1: on disk after A6
                                 bool(glob.glob(os.path.join(target, "part-*.parquet"))))
                print("WROTE %s %d rows, %d part files"
                      % (target, r["a4"]["rows"], len(glob.glob(os.path.join(target, "part-*.parquet")))))
                c = r["counts"]
                log_row = spark.createDataFrame(
                    [(b, r["a2"]["rows"], c["inserted"], c["updated"], c["unchanged"], c["stale"], c["conflict"],
                      r["a4"]["rows"], r["a4"]["checksum"])], LOG_SCHEMA)
                ok, _ = act("A7", lambda: write_log_row(log_row, log_dir, LOG_WRITE_OPTIONS), b)
                if not ok:
                    break
                print("WROTE %s" % os.path.join(log_dir, "batch_id=%s" % b))
                r["f1_log"] = bool(glob.glob(os.path.join(log_dir, "batch_id=%s" % b, "part-*.parquet")))  # after A7
                back = spark.read.parquet(target)

                def read_back():
                    res = {"rows": back.count(), "schema": back.schema.simpleString(),
                           "missing": nxt.exceptAll(back).count(), "extra": back.exceptAll(nxt).count()}
                    if mode == "empty":
                        res["vs_baseline"] = (back.exceptAll(base).count(), base.exceptAll(back).count())
                    return res
                ok, r["a8"] = act("A8", read_back, b)
                if not ok:
                    break
                a8 = r["a8"]
                print("READ BACK as-of-%s rows=%d; schema %s; rows %s"
                      % (b, a8["rows"], "kept" if a8["schema"] == EXPECTED_STATE else "CHANGED",
                         "equal both ways" if (a8["missing"], a8["extra"]) == (0, 0)
                         else "missing=%d extra=%d" % (a8["missing"], a8["extra"])))
                backs[b] = back
                current, prev_rows = back, r["a4"]["rows"]
            if failed:
                stopped = "stopped after failed action %s" % failed[0][0]

            # S7 A9 the log; A10 the replay; A11 named bookings and the profile -----------------
            if not failed and stopped is None or (stopped or "").startswith("stopped after"):
                if not failed and os.path.exists(log_dir):
                    ok, rows = act("A9", lambda: (lambda log: (log.schema.simpleString(),
                                                               log.orderBy("batch_id").collect()))(
                        spark.read.schema(LOG_SCHEMA).parquet(log_dir).select(*LOG_COLUMNS)))
                    if ok:
                        a9 = {"schema": rows[0], "rows": [x.asDict() for x in rows[1]]}
                        print("LOG %d batches: %s" % (len(a9["rows"]), ", ".join(x["batch_id"] for x in a9["rows"])))
                elif not failed:
                    print("LOG 0 batches: %s does not exist" % log_dir)
                if mode == "mutation" and not failed:
                    rr = rec.get(MUTATION_REFUSED)
                    if (rec.get("2026-03-06", {}).get("gate") == [] and rr and rr.get("gate")
                            == ["conflict 1 (%s)" % ", ".join(MUTATION_CONFLICT)] and "2026-03-08" not in rec):
                        print("G1 PASS (planted refusal found: batch %s conflict 1: %s)"
                              % (MUTATION_REFUSED, ", ".join(MUTATION_CONFLICT)))
                if mode == "normal" and not failed and all(b in backs for b in NAMED_BATCHES):
                    final = backs["2026-03-08"]

                    def replay():
                        st, res = final, []
                        for b, _f in batches:
                            cl = classify(st, deltas[b])
                            cnt = {o: 0 for o in OUTCOMES}
                            for x in cl.groupBy("outcome").count().collect():
                                cnt[x["outcome"]] = cnt.get(x["outcome"], 0) + x["count"]
                            res.append((b, cnt))
                            st = next_state(st, cl)
                        return res, (st.exceptAll(final).count(), final.exceptAll(st).count())
                    ok, a10 = act("A10", replay)
                    if ok:
                        for b, cnt in a10[0]:
                            print("REPLAY %s %s" % (b, outcome_text(cnt, OUTCOMES)))
                        if a10[1] == (0, 0):
                            print("REPLAY state equal to as-of-2026-03-08 both ways")
                        else:
                            print("REPLAY state differs from as-of-2026-03-08: missing=%d extra=%d" % a10[1])
                    if ok:
                        ts = lambda c: F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss'Z'")  # noqa: E731
                        line = F.concat_ws(",", "appointment_id", "patient_id", "facility_code",
                                           ts("scheduled_start_utc"), "status",
                                           F.col("source_sequence").cast("string"), ts("extracted_at_utc"))

                        def named_and_profile():
                            got = {}
                            for b in NAMED_BATCHES:
                                got[b] = [x.asDict() for x in backs[b].filter(F.col("appointment_id").isin(sorted(NAMED)))
                                          .select("appointment_id", line.alias("line"),
                                                  F.unix_seconds("scheduled_start_utc").alias("start_s"),
                                                  F.unix_seconds("extracted_at_utc").alias("extracted_s")).collect()]
                            prof = final.groupBy("facility_code", "status").count().collect()
                            return got, {(x["facility_code"], x["status"]): x["count"] for x in prof}
                        ok, a11 = act("A11", named_and_profile)
                        if ok:
                            for aid in sorted(NAMED):
                                for b in NAMED_BATCHES:
                                    for x in a11[0][b]:
                                        if x["appointment_id"] == aid:
                                            print("NAMED %s %s %s" % (aid, b, x["line"]))
                            print("FINAL BY CLINIC AND STATUS")
                            prof = a11[1]
                            clinics = sorted({k[0] for k in prof}, key=lambda c: (c is None, c or ""))
                            statuses = list(STATUS_COLS) + sorted({k[1] for k in prof if k[1] not in STATUS_COLS},
                                                                  key=lambda s: (s is None, s or ""))
                            for c in clinics:
                                print("  %s  %s" % (show(c), " ".join("%s=%d" % (show(s), prof.get((c, s), 0))
                                                                      for s in statuses)))
                            print("  cells=%d" % len(prof))
                if failed and stopped is None:
                    stopped = "stopped after failed action %s" % failed[0][0]

        # S8 census (status tracker; no new Spark work) -------------------------------------
        tracker = sc.statusTracker()
        keys = []
        for lab, _, _, per in LABELS:
            keys += [(lab, b) for b, _ in batches] if per else [(lab, None)]
        census = {}
        for key in keys:
            infos = []
            for jid in sorted(tracker.getJobIdsForGroup(group_id(*key))):
                ji = tracker.getJobInfo(jid)
                infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
            census[key] = infos
        no_group_infos = []
        for jid in sorted(tracker.getJobIdsForGroup(None)):
            ji = tracker.getJobInfo(jid)
            no_group_infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
        rows = []
        for key in keys:
            lab, b = key
            infos = census[key]
            if key not in ran:
                continue
            if lab == "P1":
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab.startswith("I"):
                outcome = "recorded"
            elif key in failed:
                outcome = "FAILED"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab + (" " + b if b else ""), len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # Checks --------------------------------------------------------------------------
        failed_labels = {lab for lab, _ in failed}
        ran_labels = {lab for lab, _ in ran}

        def need(cid, labels):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else True."""
            for lab in labels:
                if lab in failed_labels:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                    return False
            for lab in labels:
                if lab not in ran_labels:
                    checks.put(cid, "SKIPPED", stopped or "%s not run" % lab)
                    return False
            return True

        def per_batch(cid, key, test, ok_text):
            """Run test(b, r) for every batch that has `key`; FAIL names the first batch that failed."""
            for b in order:
                if key in rec[b]:
                    why = test(b, rec[b])
                    if why:
                        checks.put(cid, "FAIL", why)
                        return
            checks.put(cid, "PASS", ok_text)

        measured = [b for b in order if "a2" in rec[b]]
        counted = [b for b in order if "counts" in rec[b]]
        stated = [b for b in order if "a4" in rec[b]]
        written = [b for b in order if rec[b]["written"]]
        read_back = [b for b in order if "a8" in rec[b]]
        if need("B1", ("A1",)):
            ok_b1 = a1["rows"] == n_lines["baseline"] == a1["distinct"] == BASELINE_ROWS
            checks.put("B1", *(("PASS", "read %d = file %d = distinct %d" % (a1["rows"], n_lines["baseline"],
                                                                          a1["distinct"])) if ok_b1 else
                               ("FAIL", "baseline read=%d file=%d distinct=%d" % (a1["rows"], n_lines["baseline"],
                                                                                 a1["distinct"]))))
        if schemas:
            bad = [(w, s) for w, s in schemas.items() if s != EXPECTED_STATE]
            checks.put("S1", *(("FAIL", "%s %s" % bad[0]) if bad else
                               ("PASS", "baseline, %d extracts and %d next states" % (
                                   sum(k.startswith("extract") for k in schemas),
                                   sum(k.startswith("state") for k in schemas)))))
        elif any("p1_error" in rec[b] for b in order):
            checks.put("S1", "FAIL", "P1 raised")
        else:
            checks.put("S1", "SKIPPED", stopped or "not run")
        if measured:
            per_batch("B2", "a2", lambda b, r: None if r["a2"]["rows"] == n_lines[b] else
                      "%s read=%d file=%d" % (b, r["a2"]["rows"], n_lines[b]),
                      "; ".join("%s %d" % (b, rec[b]["a2"]["rows"]) for b in measured))
            per_batch("K2", "a2", lambda b, r: None if (r["a2"]["distinct"] == r["a2"]["rows"] and not
                                                         r["a2"]["null_id"] and not r["a2"]["null_sequence"]) else
                      "%s rows=%d distinct=%d null_id=%d null_sequence=%d" % (
                          b, r["a2"]["rows"], r["a2"]["distinct"], r["a2"]["null_id"], r["a2"]["null_sequence"]),
                      "one record per booking in %d extracts" % len(measured))
        else:
            for cid in ("B2", "K2"):
                need(cid, ("A2",)) and checks.put(cid, "SKIPPED", stopped or "A2 not run")
        if need("Q1", ("A3",)):
            table = EXPECTED_OUTCOMES[mode]
            why = None
            for b in counted:
                c = rec[b]["counts"]
                if b not in table:
                    why = "unexpected batch %s" % b
                    break
                for o, want in zip(OUTCOMES, table[b]):
                    if c[o] != want:
                        why = "%s %s=%d expected %d" % (b, o, c[o], want)
                        break
                if why is None and rec[b]["unexpected"]:
                    why = "%s unexpected outcome %s" % (b, show(rec[b]["unexpected"][0][0]))
                if why:
                    break
            if why is None:
                missing = [b for b in table if b not in counted]
                if missing:
                    why = "%s not classified" % missing[0]
            checks.put("Q1", *(("FAIL", why) if why else
                               ("PASS", "; ".join("%s %s" % (b, "/".join(str(v) for v in table[b])) for b in table))))
        if counted:
            per_batch("R1", "counts", lambda b, r: None if r["a2"]["rows"] == sum(r["counts"][o] for o in OUTCOMES)
                      else "%s %d != %s" % (b, r["a2"]["rows"], " + ".join(str(r["counts"][o]) for o in OUTCOMES)),
                      "every incoming record once in %d batches" % len(counted))
        else:
            need("R1", ("A3",)) and checks.put("R1", "SKIPPED", stopped or "A3 not run")
        if stated:
            per_batch("K1", "a4", lambda b, r: None if r["a4"]["rows"] == r["a4"]["distinct"] else
                      "%s rows=%d distinct=%d" % (b, r["a4"]["rows"], r["a4"]["distinct"]),
                      "one row per booking in %d states" % len(stated))
            per_batch("R4", "a4", lambda b, r: None if r["a4"]["rows"] == r["prev_rows"] + r["counts"]["inserted"]
                      else "%s rows=%d expected %d + %d" % (b, r["a4"]["rows"], r["prev_rows"],
                                                            r["counts"]["inserted"]),
                      " ".join("%d" % rec[b]["a4"]["rows"] for b in stated))
        else:
            for cid in ("K1", "R4"):
                need(cid, ("A4",)) and checks.put(cid, "SKIPPED", stopped or "A4 not run")
        if need("C1", ("A1",)):
            why = None
            if a1["checksum"] != BASELINE_CHECKSUM:
                why = "baseline checksum=%d expected %d" % (a1["checksum"], BASELINE_CHECKSUM)
            for b in written:
                want = EXPECTED_CHECKSUM[mode].get(b)
                if why is None and want is not None and rec[b]["a4"]["checksum"] != want:
                    why = "%s checksum=%d expected %d" % (b, rec[b]["a4"]["checksum"], want)
            checks.put("C1", *(("FAIL", why) if why else
                               ("PASS", "baseline %d; %s" % (a1["checksum"], "; ".join(
                                   "%s %d" % (b, rec[b]["a4"]["checksum"]) for b in written
                                   if b in EXPECTED_CHECKSUM[mode]) or "no state written"))))
        gated = [b for b in order if "gate" in rec[b]]
        if gated:
            why = None
            if mode == "mutation":
                for b in gated:
                    g = rec[b]["gate"]
                    if b == MUTATION_REFUSED and not g:
                        why = "gate open %s" % b
                    elif b == MUTATION_REFUSED and g != ["conflict 1 (%s)" % ", ".join(MUTATION_CONFLICT)]:
                        why = "gate closed %s: %s expected conflict only" % (b, ", ".join(g))
                    elif b != MUTATION_REFUSED and g:
                        why = "gate closed %s: %s" % (b, ", ".join(g))
                    if why:
                        break
                if why is None and MUTATION_REFUSED not in gated:
                    why = "%s not gated" % MUTATION_REFUSED
                if why is None and "2026-03-08" in rec:
                    why = "2026-03-08 applied"
                ok_text = "open 2026-03-06; closed %s for conflict 1 (%s) only; 2026-03-08 not applied" % (
                    MUTATION_REFUSED, ", ".join(MUTATION_CONFLICT))
            else:
                for b in gated:
                    if rec[b]["gate"]:
                        why = "gate closed %s: %s" % (b, ", ".join(rec[b]["gate"]))
                        break
                ok_text = "open for %s" % ", ".join(gated)
            checks.put("G1", *(("FAIL", why) if why else ("PASS", ok_text)))
        else:
            need("G1", ("A4",)) and checks.put("G1", "SKIPPED", stopped or "no batch gated")
        compared = [b for b in order if "a5" in rec[b]]
        if failed_labels & {"A5"}:
            checks.put("I2", "FAIL", "action failed: A5")
        elif gated:
            per_batch("I2", "a5", lambda b, r: None if r["a5"] == (0, 0) else
                      "as-of-%s differs from the previous run: missing=%d extra=%d" % ((b,) + r["a5"]),
                      ("%s rewritten identically" % ", ".join(compared)) if compared else
                      "first write for every batch")
        else:
            checks.put("I2", "SKIPPED", stopped or "no batch gated")
        if written:
            why = None
            for b in written:  # what each write left, observed straight after it (Section 20.5.7)
                sd = state_dir(b)
                ld = os.path.join(log_dir, "batch_id=%s" % b)
                success, parts = rec[b]["f1_state"]
                log_parts = rec[b].get("f1_log")
                if log_parts is None:
                    log_parts = bool(glob.glob(os.path.join(ld, "part-*.parquet")))
                if not success:
                    why = "%s missing" % os.path.join(sd, "_SUCCESS")
                elif not parts:
                    why = "%s missing" % os.path.join(sd, "part-*.parquet")
                elif not log_parts:
                    why = "%s missing" % ld
                if why:
                    break
            checks.put("F1", *(("FAIL", why) if why else
                               ("PASS", "_SUCCESS and part files for %d states; a log partition for each, "
                                        "each observed straight after its write" % len(written))))
        else:
            need("F1", ("A6", "A7")) and checks.put("F1", "SKIPPED", stopped or "nothing written")
        if read_back:
            per_batch("R2", "a8", lambda b, r: None if r["a8"]["rows"] == r["a4"]["rows"] else
                      "%s written=%d counted=%d" % (b, r["a8"]["rows"], r["a4"]["rows"]),
                      " ".join("%d" % rec[b]["a8"]["rows"] for b in read_back))
            per_batch("S3", "a8", lambda b, r: None if r["a8"]["schema"] == EXPECTED_STATE else
                      "%s read back as %s" % (b, r["a8"]["schema"]), "%d states read back with the S1 types"
                      % len(read_back))
            per_batch("R3", "a8", lambda b, r: None if (r["a8"]["missing"], r["a8"]["extra"]) == (0, 0) else
                      "%s missing=%d extra=%d" % (b, r["a8"]["missing"], r["a8"]["extra"]),
                      "missing=0 extra=0 for %d states" % len(read_back))
        else:
            for cid in ("R2", "S3", "R3"):
                need(cid, ("A8",)) and checks.put(cid, "SKIPPED", stopped or "nothing read back")
        if a9 is not None:
            want = EXPECTED_LOG[mode]
            got_ids = [x["batch_id"] for x in a9["rows"]]
            why = None
            if sorted(got_ids) != sorted(want):
                missing = [b for b in want if b not in got_ids]
                repeated = sorted({b for b in got_ids if got_ids.count(b) > 1})
                extra = sorted({b for b in got_ids if b not in want})
                parts = [("missing", missing), ("repeated", repeated), ("unexpected", extra)]
                why = "log rows=%d expected %d (%s)" % (len(got_ids), len(want), "; ".join(
                    "%s %s" % (k, ", ".join(v)) for k, v in parts if v))
            else:
                for x in a9["rows"]:
                    r = rec.get(x["batch_id"])
                    if r is None or "a4" not in r:
                        why = "log %s has no measured batch" % x["batch_id"]
                        break
                    c = r["counts"]
                    exp = {"rows_in": r["a2"]["rows"], "inserted": c["inserted"], "updated": c["updated"],
                           "unchanged": c["unchanged"], "stale": c["stale"], "conflict": c["conflict"],
                           "state_rows": r["a4"]["rows"], "state_checksum": r["a4"]["checksum"]}
                    for col in LOG_COLUMNS[1:]:
                        if x[col] != exp[col]:
                            why = "log %s %s=%s expected %s" % (x["batch_id"], col, show(x[col]), exp[col])
                            break
                    if why:
                        break
            checks.put("L1", *(("FAIL", why) if why else
                               ("PASS", "one row per written batch (%s), each equal to A2, A3 and A4"
                                % ", ".join(got_ids))))
            checks.put("S2", *(("PASS", "") if a9["schema"] == EXPECTED_LOG_SCHEMA else
                               ("FAIL", "log %s" % a9["schema"])))
        else:
            for cid in ("L1", "S2"):
                need(cid, ("A9",)) and checks.put(cid, "SKIPPED", stopped or "A9 not run")
        if mode != "normal":
            for cid in ("I1", "J1", "W1"):
                checks.put(cid, "SKIPPED", "%s mode" % mode)
        else:
            if need("I1", ("A10",)):
                why = None
                for b, cnt in a10[0]:
                    for o, w in zip(OUTCOMES, REPLAY[b]):
                        if cnt.get(o, 0) != w:
                            why = "replay %s %s=%d expected %d" % (b, o, cnt.get(o, 0), w)
                            break
                    if why:
                        break
                if why is None and a10[1] != (0, 0):
                    why = "replay changed the state: missing=%d extra=%d" % a10[1]
                checks.put("I1", *(("FAIL", why) if why else
                                   ("PASS", "replay 0/0/38/2/0, 0/0/38/2/0, 0/0/40/0/0; state equal both ways")))
            if need("J1", ("A11",)):
                why = None
                for aid in sorted(NAMED):
                    for b, want in zip(NAMED_BATCHES, NAMED[aid]):
                        got = [x for x in a11[0][b] if x["appointment_id"] == aid]
                        if want is None and got:
                            why = "%s %s %s expected absent" % (aid, b, got[0]["line"])
                        elif want is not None and len(got) != 1:
                            why = "%s %s rows=%d expected %s" % (aid, b, len(got), want)
                        elif want is not None and got[0]["line"] != want:
                            why = "%s %s %s expected %s" % (aid, b, got[0]["line"], want)
                        elif want is not None and aid in NAMED_SECONDS:
                            s = (got[0]["start_s"], got[0]["extracted_s"])
                            if s != NAMED_SECONDS[aid]:
                                why = "%s %s unix_seconds %s expected %s" % (aid, b, s, NAMED_SECONDS[aid])
                        if why:
                            break
                    if why:
                        break
                checks.put("J1", *(("FAIL", why) if why else
                                   ("PASS", "%d bookings in 3 states; A20-0001 unix_seconds 1772442900, 1772719200"
                                    % len(NAMED))))
            if need("W1", ("A11",)):
                prof = a11[1]
                why = None
                if len(prof) != 15:
                    why = "cells=%d expected 15" % len(prof)
                else:
                    for c in CLINICS:
                        for s, w in zip(STATUS_COLS, PROFILE[c]):
                            if prof.get((c, s)) != w:
                                why = "%s %s=%s expected %d" % (c, s, show(prof.get((c, s))), w)
                                break
                        if why:
                            break
                checks.put("W1", *(("FAIL", why) if why else ("PASS", "15 cells; total %d" % sum(prof.values()))))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif need("E1", ("A2", "A3", "A4", "A8")):
            r = rec.get("2026-03-06", {})
            why = None
            if "a8" not in r:
                why = "state for 2026-03-06 not written and read back"
            elif r["a2"]["rows"] or any(r["counts"][o] for o in OUTCOMES):
                why = "in=%d %s" % (r["a2"]["rows"], outcome_text(r["counts"], OUTCOMES))
            elif r["a4"]["rows"] != BASELINE_ROWS or r["a4"]["checksum"] != BASELINE_CHECKSUM:
                why = "state rows=%d checksum=%d expected %d, %d" % (r["a4"]["rows"], r["a4"]["checksum"],
                                                                    BASELINE_ROWS, BASELINE_CHECKSUM)
            elif r["a8"]["vs_baseline"] != (0, 0):
                why = "state vs baseline missing=%d extra=%d" % r["a8"]["vs_baseline"]
            checks.put("E1", *(("FAIL", why) if why else
                               ("PASS", "0 in, every outcome 0; the state written is the baseline: 500 rows, "
                                        "checksum %d, exceptAll 0 and 0" % BASELINE_CHECKSUM)))
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif need("M1", ("A3",)):
            r = rec.get(MUTATION_REFUSED, {})
            why = None
            want = EXPECTED_OUTCOMES["mutation"][MUTATION_REFUSED]
            if "counts" not in r:
                why = "%s not classified" % MUTATION_REFUSED
            elif tuple(r["counts"][o] for o in OUTCOMES) != want:
                why = "%s %s expected %s" % (MUTATION_REFUSED, "/".join(str(r["counts"][o]) for o in OUTCOMES),
                                             "/".join(str(v) for v in want))
            elif r["counts"]["conflict_ids"] != MUTATION_CONFLICT:
                why = "conflict %s expected %s" % (", ".join(r["counts"]["conflict_ids"]),
                                                   ", ".join(MUTATION_CONFLICT))
            else:
                for b in ("2026-03-07", "2026-03-08"):
                    if os.path.exists(state_dir(b)):
                        why = "%s exists" % state_dir(b)
                        break
            if why is None and (a9 is None or len(a9["rows"]) != 1 or a9["rows"][0]["batch_id"] != "2026-03-06"):
                why = "log rows=%s expected 1" % ("-" if a9 is None else len(a9["rows"]))
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "2026-03-07 25/12/2/0/1, conflict A20-0079; as-of-2026-03-07 and "
                                        "as-of-2026-03-08 do not exist; log 1 row (2026-03-06)")))

        # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
        p1_jobs = [j for key in keys if key[0] == "P1" for j, _ in census[key]]
        if stopped is not None and not stopped.startswith("stopped after"):
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "mutation":
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", "mutation mode")
        else:
            if p1_jobs:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)" % (len(p1_jobs), ",".join(map(str, p1_jobs))))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            if mode == "normal":
                seen, dupj, bad, silent = {}, [], [], []
                for key in keys:
                    for jid, _status in census[key]:
                        if jid in seen:
                            dupj.append(jid)
                        seen[jid] = key
                for key in keys:
                    if key[0] not in ACTION_LABELS or key not in ran:
                        continue
                    if not census[key]:
                        silent.append(key[0] + (" " + key[1] if key[1] else ""))
                    for jid, status in census[key]:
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

        # Summary, pause and exit -------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        if stopped is None or stopped.startswith("stopped after"):
            if mode == "mutation":
                if passed(("S1", "S2", "S3")):
                    print("SCHEMA OK")
            else:
                if passed(("Q1", "C1") + (("J1", "W1") if mode == "normal" else ("E1",))):
                    print("BUSINESS OK")
                if passed(("S1", "S2", "S3")):
                    print("SCHEMA OK")
                if passed(("B1", "B2", "K2", "R1", "K1", "R4")):
                    print("RECONCILED OK")
                if passed(("F1", "R2", "R3")):
                    print("WRITTEN OK")
                if passed(("I1", "I2", "L1") if mode == "normal" else ("I2", "L1")):
                    print("IDEMPOTENT OK")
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
