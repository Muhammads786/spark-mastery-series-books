"""Chapter 29 scratch copies (Section 29.6 3a-3g; ex01 n1-n3; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch29/scratch/<name>/ holding
a copy of the application, of labs/ch29/eventtime.py (or the ex02 starter module for the ex02 cases) and of
Chapter 28's labs/ch28/streaming.py (the application's STREAM_DIR points there; its own directory supplies
eventtime.py), and writes under output/ch29/scratch/<name>/<mode>/. Experiments that change a check's expected values
change them only in the scratch copy (Section 29.6): 3a and 3b change EXPECTED_V0's WATERMARK, the "-single" variants
set spark.sql.streaming.statefulOperator.allowMultiple=false and change EXPECTED_V0 to match. Every change is an
exact text replacement that must match exactly once (otherwise the tool refuses, exit 1). Every scratch application
also prints SCRATCH HOURS (the hourly table's total per Sydney hour and per clinic) and SCRATCH STATE (per batch and
state operator: rows in state, rows dropped by the watermark, duplicate rows dropped). The unified diff and the
SHA-256 of every written file are printed.

    python tools/ch29_scratch.py <variant>
    python labs/ch29/scratch/<variant>/healix_late.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch29")
APP, MOD = os.path.join(L, "healix_late.py"), os.path.join(L, "eventtime.py")
EX02_MOD = os.path.join(L, "ex02", "eventtime.py")
STREAM = os.path.join("labs", "ch28", "streaming.py")
DIR_REF = 'STREAM_DIR = os.path.join("labs", "ch28")\n'
OUT_REF = 'OUT_BASE = os.path.join("output", "ch29")\n'
UPDATE_LOG = '        print("UPDATE LOG %d rows in %d batches" % (len(a1), len(per_batch)))\n'
STATE_PRINT = ('        for _p in progress:  # scratch\n'
               '            if "batchId" in _p:\n'
               '                print("SCRATCH STATE batch=%s %s" % (_p["batchId"], [(o.get("operatorName"), '
               'o.get("numRowsTotal"), o.get("numRowsDroppedByWatermark"), '
               '(o.get("customMetrics") or {}).get("numDroppedDuplicateRows")) for o in (_p.get("stateOperators") or [])]))\n')
HOURLY = '        print("HOURLY %d rows, total %d" % (len(a2), sum(r[3] for r in a2)))\n'
HOURS_PRINT = ('        _hours, _clinics = Counter(), Counter()  # scratch\n'
               '        for _r in a2:\n'
               '            _hours[_r[0]] += _r[3]\n'
               '            _clinics[_r[1]] += _r[3]\n'
               '        print("SCRATCH HOURS %s clinics %s" % (sorted(_hours.items(), key=str), sorted(_clinics.items(), key=str)))\n')
V0_REF = '"spark.sql.streaming.statefulOperator.allowMultiple": "true", "WATERMARK": "2 hours"}\n'
UI_CONF = '             .config("spark.ui.enabled", "true").getOrCreate())\n'
SINGLE_CONF = ('             .config("spark.sql.streaming.statefulOperator.allowMultiple", "false")  # scratch: allowMultiple off\n'
               + UI_CONF)
WM_REF = 'WATERMARK = "2 hours"\n'
DEDUP = ('    return (events.withWatermark("event_time_utc", delay)\n'
         '                  .dropDuplicates(["event_id", "event_time_utc"]))\n')
STARTER = '                  .dropDuplicates())\n'
MAXFILES = '            .option("maxFilesPerTrigger", 1)\n'
FOREACH = '             .outputMode("update").foreachBatch(write_updates(resolved))\n'
PLAN_DONE = '        plan = buf.getvalue()\n'
MUT_BRANCH = '    if mode == "mutation":\n        if conflicts == [PLANTED]'
GATE = '    want_redelivered = 20 if mode == "normal" else 0\n    if bad or clinics_bad or conflicts or redelivered != want_redelivered:\n'
HOURLY_TABLE = ('    latest = Window.partitionBy("hour_start_utc", "facility_code", "status").orderBy(F.col("batch_id").desc())\n'
                '    return (updates.withColumn("r", F.row_number().over(latest))\n'
                '                   .where(F.col("r") == 1)\n'
                '                   .select("hour_start_utc", "hour_local", "facility_code", "status", "events"))\n')
LOCAL_LABEL = '                    F.date_format(F.from_utc_timestamp(F.col("w.start"), zone[F.col("facility_code")]),\n'
WINDOW = '    w = F.window("event_time_utc", "1 hour")\n'


def v0(wm=None, single=False):
    new = V0_REF
    if single:
        new = new.replace('allowMultiple": "true"', 'allowMultiple": "false"')
    if wm:
        new = new.replace('"2 hours"', '"%s"' % wm)
    return [(V0_REF, new.replace("}\n", "}  # scratch: expected values changed here only\n"))]


def single():
    return [(UI_CONF, SINGLE_CONF)] + v0(single=True)


def variants():
    """name -> (what it shows, module base, app edits, eventtime edits, streaming edits)."""
    wm4 = [(WM_REF, 'WATERMARK = "4 hours"  # 3a\n')]
    wm30 = [(WM_REF, 'WATERMARK = "30 minutes"  # 3b\n')]
    nodedup = [(DEDUP, '    return events.withWatermark("event_time_utc", delay)  # 3c: no dropDuplicates\n')]
    fixkey = [(STARTER, '                  .dropDuplicates(["event_id", "event_time_utc"]))  # the correct key\n')]
    return {
        "3a": ('WATERMARK = "4 hours"', MOD, v0("4 hours"), wm4, []),
        "3b": ('WATERMARK = "30 minutes" (default allowMultiple)', MOD, v0("30 minutes"), wm30, []),
        "3b-single": ('WATERMARK = "30 minutes", allowMultiple off', MOD,
                      [(UI_CONF, SINGLE_CONF)] + [(V0_REF, v0("30 minutes", True)[0][1])], wm30, []),
        "3c": ("deduplicated without dropDuplicates (default allowMultiple)", MOD, [], nodedup, []),
        "3c-single": ("deduplicated without dropDuplicates, allowMultiple off", MOD, single(), nodedup, []),
        "3d": ("Chapter 28's event_stream without maxFilesPerTrigger (scratch copy)", MOD, [], [],
               [(MAXFILES, "            # 3d: no maxFilesPerTrigger\n")]),
        "3e": ("append mode, H written to a Parquet file sink hourly_append/ instead of foreachBatch", MOD,
               [(FOREACH, '             .outputMode("append").format("parquet")  # 3e\n'
                          '             .option("path", os.path.join(resolved, "hourly_append"))\n'),
                (PLAN_DONE, PLAN_DONE + '        _ha = spark.read.parquet(os.path.join(resolved, "hourly_append")).collect()  # 3e\n'
                                        '        print("3e HOURLY_APPEND %d rows, total %d, hours %s" % (len(_ha), '
                                        'sum(r["events"] for r in _ha), sorted(Counter(r["hour_local"] for r in _ha).items())))\n')],
               [], []),
        "3f": ("each progress entry's eventTime printed", MOD,
               [(PLAN_DONE, PLAN_DONE + '        for _p in progress:  # 3f\n'
                                        '            print("3f EVENTTIME batch=%s %s" % (_p.get("batchId"), '
                                        'json.dumps(_p.get("eventTime"), sort_keys=True, default=str)))\n')], [], []),
        "3g": ("G1's stop removed; the mutation files streamed", MOD,
               [(MUT_BRANCH, '    if mode == "mutation" and False:  # 3g: G1 does not stop\n        if conflicts == [PLANTED]'),
                (GATE, '    want_redelivered = 20 if mode in ("normal", "mutation") else 0  # 3g\n'
                       '    if bad or clinics_bad or (conflicts and mode != "mutation") or redelivered != want_redelivered:  # 3g\n')],
               [], []),
        "n1": ("deduplicated without withWatermark", MOD, [],
               [(DEDUP, '    return events.dropDuplicates(["event_id", "event_time_utc"])  # n1: no withWatermark\n')], []),
        "n2": ("hour_local without from_utc_timestamp", MOD, [],
               [(LOCAL_LABEL, '                    F.date_format(F.col("w.start"),  # n2: no from_utc_timestamp\n')], []),
        "n3": ("the window on emitted_at_utc", MOD, [],
               [(WINDOW, '    w = F.window("emitted_at_utc", "1 hour")  # n3\n')], []),
        "ex02-n1": ('ex02: dropDuplicates(["event_id", "event_time_utc", "emitted_at_utc"])', EX02_MOD, [],
                    [(STARTER, '                  .dropDuplicates(["event_id", "event_time_utc", "emitted_at_utc"]))  # ex02 n1\n')], []),
        "ex02-n2": ('ex02: the correct key and WATERMARK = "24 hours" (the learner\'s change only)', EX02_MOD, [],
                    fixkey + [(WM_REF, 'WATERMARK = "24 hours"  # ex02 n2\n')], []),
        "ex02-n2-v0": ('ex02 n2 with EXPECTED_V0 changed to "24 hours" in the scratch copy', EX02_MOD, v0("24 hours"),
                       fixkey + [(WM_REF, 'WATERMARK = "24 hours"  # ex02 n2\n')], []),
        "ex02-n3": ("ex02: the correct key and hourly_table sums events over the update log", EX02_MOD, [],
                    fixkey + [(HOURLY_TABLE, '    return (updates.groupBy("hour_start_utc", "hour_local", "facility_code", "status")\n'
                                             '                   .agg(F.sum("events").alias("events")))  # ex02 n3\n')], []),
    }


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply_edits(src, edits, label):
    with open(src, encoding="utf-8") as fh:
        text = fh.read()
    out = text
    for old, new in edits:
        n = out.count(old)
        if n != 1:
            print("REFUSED %s: replacement target found %d times in %s: %r" % (label, n, src, old[:80]))
            sys.exit(1)
        out = out.replace(old, new)
    return text, out


def write(path, text):
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    print("wrote %s bytes=%d sha256=%s" % (path, os.path.getsize(path), sha256(path)))


def main(argv):
    table = variants()
    if len(argv) != 1 or argv[0] not in table:
        sys.stderr.write("usage: ch29_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, mod, app_edits, et_edits, st_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF, 'STREAM_DIR = os.path.join("labs", "ch29", "scratch", "%s")  # scratch copy\n' % name),
                 (OUT_REF, 'OUT_BASE = os.path.join("output", "ch29", "scratch", "%s")  # scratch output\n' % name),
                 (UPDATE_LOG, UPDATE_LOG + STATE_PRINT), (HOURLY, HOURLY + HOURS_PRINT)] + app_edits
    results = [(APP, "healix_late.py") + apply_edits(APP, app_edits, name),
               (mod, "eventtime.py") + apply_edits(mod, et_edits, name),
               (STREAM, "streaming.py") + apply_edits(STREAM, st_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_late.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
