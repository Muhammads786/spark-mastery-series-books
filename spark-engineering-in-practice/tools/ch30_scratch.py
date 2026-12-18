"""Chapter 30 scratch copies (Section 30.6 3a-3h; Section 30.7 "see it"; ex01 n1-n3; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch30/scratch/<name>/ holding
copies of the application, of labs/ch30/recovery.py, of Chapter 29's labs/ch29/eventtime.py (or the ex02 starter
module for the ex02 cases) and of Chapter 28's labs/ch28/streaming.py; the application's STREAM_DIR and
EVENTTIME_DIR point there, and it writes under output/ch30/scratch/<name>/<mode>/. Experiments that change a check's
expected values change them only in the scratch copy (3a: EXPECTED_V0's CRASH_BATCH). Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1). Every scratch application also
re-reads the live update log after the replay and prints SCRATCH LIVE LOG and SCRATCH TABLE lines (the log's batches,
rows and duplicate keys, and the hourly table built from it against A3). The unified diff and the SHA-256 of every
written file are printed.

3c is two processes: the first ends with os._exit(70) inside batch 6's foreachBatch call (after the sink); the second,
started with CH30_3C_RESUME=1, keeps output/ch30/scratch/3c/normal/, skips runs 1 and 2 (run 1's progress is read
from the file the first process saved; Q-L2's error text does not exist and is replaced by a labelled placeholder),
and runs A1, the restart and the rest.

    python tools/ch30_scratch.py <variant>
    python labs/ch30/scratch/<variant>/healix_recovery.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch30")
APP, REC = os.path.join(L, "healix_recovery.py"), os.path.join(L, "recovery.py")
MOD, EX02_MOD = os.path.join("labs", "ch29", "eventtime.py"), os.path.join(L, "ex02", "eventtime.py")
STREAM = os.path.join("labs", "ch28", "streaming.py")
DIR_REF = 'STREAM_DIR = os.path.join("labs", "ch28")\n'
ET_REF = 'EVENTTIME_DIR = os.path.join("labs", "ch29")\n'
OUT_REF = 'OUT_BASE = os.path.join("output", "ch30")\n'
CENSUS = '        cc = checkpoint_census(ck)\n'
LIVE_AFTER = ('        _live, _ = read_log(updates_dir)  # scratch: the live log again, after the replay\n'
              '        print("SCRATCH LIVE LOG after replay batches=%s rows=%s duplicates=%d" % log_facts(_live))\n'
              '        if _live:\n'
              '            _t = sorted((r["hour_local"], r["facility_code"], r["status"], r["events"])\n'
              '                        for r in hourly_table(spark.read.parquet(updates_dir)).collect())\n'
              '            _a, _b = {r[:3]: r[3] for r in _t}, {r[:3]: r[3] for r in a3}\n'
              '            print("SCRATCH TABLE from live log after replay %d rows, total %d, differs from A3 in %d rows: %s" % (\n'
              '                len(_t), sum(r[3] for r in _t), sum(1 for k in set(_a) | set(_b) if _a.get(k, 0) != _b.get(k, 0)),\n'
              '                sorted((k, _b.get(k, 0), _a.get(k, 0)) for k in set(_a) | set(_b) if _a.get(k, 0) != _b.get(k, 0))))\n')
V0_REF = '"WATERMARK": "2 hours", "CRASH_BATCH": "6"}\n'
CRASH_REF = 'CRASH_BATCH = 6\n'
WRITE_RAISE = ('        write(batch_df, batch_id)\n'
               '        if int(batch_id) == int(crash_batch):\n'
               '            raise InjectedCrash(f"injected crash after the sink, batch {batch_id}")\n')
RAISE = '            raise InjectedCrash(f"injected crash after the sink, batch {batch_id}")\n'
RUN_DEF = 'def run_hourly(spark, incoming, checkpoint, write):\n'
RUN_Q = '    q = (hourly_counts(deduplicated(event_stream(spark, incoming))).writeStream.queryName("hourly")\n'
ST_IMPORT = 'from streaming import event_stream\n'
Q_L1 = '        prog1, err1 = run_hourly(spark, incoming, ck, write_updates(resolved))\n'
Q_L2 = '            prog2, err2 = run_hourly(spark, incoming, ck, crash_after_write(write_updates(resolved)))\n'
Q_L3 = '            prog3, err3 = run_hourly(spark, incoming, ck, write_updates(resolved))\n'
Q_R = '            prog_r, err_r = run_hourly(spark, replay_in, ck_replay, write_updates(replay_out))\n'
RMTREE = '    if os.path.exists(resolved):\n        shutil.rmtree(resolved)\n'
MK_IN = '    os.makedirs(incoming)\n'
DROP1 = '        drop(run1, incoming)\n'
DROP2 = '            drop(run2, incoming)\n'
SV_CRASH = '            print("RECORDED state versions after crash %s" % sv_crash)\n'
GROUP_L3 = '            group("Q-L3")\n'
AFTER_RESTART = '            log_line("UPDATE LOG after restart", log_final)\n'
RAW = '        live_log_raw = list(log_final_rows)  # P1 compares the raw rows on disk\n'
WRITE_REF = '        batch_df.write.mode("overwrite").parquet(f"{out}/window_updates/batch_id={batch_id}")\n'
WRITE_APPEND = ('        (batch_df.withColumn("batch_id", F.lit(batch_id)).write.mode("append").partitionBy("batch_id")\n'
                '         .parquet(f"{out}/window_updates"))\n')
EVENT_STREAM_ALL = """

def event_stream_all(spark, incoming):  # scratch 3d/3e: event_stream without the rate limit
    return (spark.readStream
            .schema(EVENT_SCHEMA)
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
            .json(incoming))
"""
RUN_ALL = """

def run_hourly_all(spark, incoming, checkpoint, write):  # scratch 3d/3e: run_hourly over event_stream_all
    q = (hourly_counts(deduplicated(event_stream_all(spark, incoming))).writeStream.queryName("hourly")
         .outputMode("update").foreachBatch(write)
         .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
    error = None
    try:
        q.awaitTermination()
    except StreamingQueryException as exc:
        error = str(exc)
    finally:
        if q.isActive:
            q.stop()
    return list(q.recentProgress), error
"""
DEDUP_EID = """

def deduplicated_eid(events, delay=WATERMARK):  # scratch 3h: the deduplication key changed to ["event_id"]
    return events.withWatermark("event_time_utc", delay).dropDuplicates(["event_id"])
"""
RUN_PARAMS = [(RUN_DEF, 'def run_hourly(spark, incoming, checkpoint, write, delay=None, dedup=None):  # scratch\n'),
              (RUN_Q, '    _dedup = dedup or deduplicated  # scratch\n'
                      '    q = (hourly_counts(_dedup(event_stream(spark, incoming), *(() if delay is None else (delay,))))'
                      '.writeStream.queryName("hourly")\n')]
OFFSETS_PRINT = ('        def _show(rel):  # scratch 3f\n'
                 '            path = os.path.join(ck, rel)\n'
                 '            if os.path.isdir(path):\n'
                 '                print("3f ls %s: %s" % (rel, sorted(os.listdir(path))))\n'
                 '            elif os.path.isfile(path):\n'
                 '                for _i, _ln in enumerate(open(path, encoding="utf-8").read().splitlines(), 1):\n'
                 '                    print("3f %s line %d: %s" % (rel, _i, _ln))\n'
                 '            else:\n'
                 '                print("3f %s: missing" % rel)\n')
RESUME_CONST = ('RESUME = os.environ.get("CH30_3C_RESUME") == "1"  # 3c: the second process\n'
                'PROG1_FILE = os.path.join(OUT_BASE, "normal-run1-progress.json")  # 3c: run 1\'s progress, saved by process 1\n')


def variants():
    """name -> (what it shows, eventtime base, app edits, recovery edits, eventtime edits, streaming edits)."""
    return {
        "3a": ("CRASH_BATCH = 7", MOD, [(V0_REF, V0_REF.replace('"6"', '"7"').replace("}\n", "}  # 3a: scratch only\n"))],
               [(CRASH_REF, "CRASH_BATCH = 7  # 3a\n")], [], []),
        "3b": ("raise before calling write (crash before the sink)", MOD, [],
               [(WRITE_RAISE, '        if int(batch_id) == int(crash_batch):  # 3b: before the sink\n'
                              '            raise InjectedCrash(f"injected crash after the sink, batch {batch_id}")\n'
                              '        write(batch_df, batch_id)\n')], [], []),
        "3c": ("a real kill: os._exit(70) in batch 6's foreachBatch, then a second process (CH30_3C_RESUME=1)", MOD,
               [(OUT_REF, OUT_REF + RESUME_CONST),
                (RMTREE, '    if os.path.exists(resolved) and not RESUME:  # 3c\n        shutil.rmtree(resolved)\n'),
                (MK_IN, '    os.makedirs(incoming, exist_ok=RESUME)  # 3c\n'),
                (DROP1, '        if not RESUME:  # 3c\n            drop(run1, incoming)\n'),
                (Q_L1, '        if RESUME:  # 3c: process 2 reads process 1\'s run-1 progress\n'
                       '            with open(PROG1_FILE, encoding="utf-8") as _fh:\n'
                       '                prog1, err1 = json.load(_fh), None\n'
                       '        else:\n'
                       '            prog1, err1 = run_hourly(spark, incoming, ck, write_updates(resolved))\n'
                       '            with open(PROG1_FILE, "w", encoding="utf-8") as _fh:\n'
                       '                json.dump(prog1, _fh, default=str)\n'),
                (DROP2, '            if not RESUME:  # 3c\n                drop(run2, incoming)\n'),
                (Q_L2, '            if RESUME:  # 3c: no exception text exists; a labelled placeholder so K1 judges the census\n'
                       '                prog2, err2 = [], ("3c placeholder: process 1 ended with os._exit(70) inside foreachBatch "\n'
                       '                                   "after the sink (InjectedCrash batch 6 was not raised)")\n'
                       '            else:\n    ' + Q_L2)],
               [(RAISE, '            print("3c os._exit(70) after the sink, batch %s" % batch_id, flush=True)  # 3c\n'
                        '            os._exit(70)\n')], [], []),
        "3d": ("the replay reads all eight files in one batch (event_stream without the rate limit), into its own log", MOD,
               [(Q_R, '            prog_r, err_r = rc.run_hourly_all(spark, replay_in, ck_replay, write_updates(replay_out))  # 3d\n')],
               [(ST_IMPORT, 'from streaming import event_stream, event_stream_all  # 3d\n'),
                ("PLACEHOLDER_APPEND", RUN_ALL)], [],
               [("PLACEHOLDER_APPEND", EVENT_STREAM_ALL)]),
        "3e": ("3d, but the replay writes into the live log (write_updates(OUT))", MOD,
               [(Q_R, '            prog_r, err_r = rc.run_hourly_all(spark, replay_in, ck_replay, write_updates(resolved))  # 3e\n')],
               [(ST_IMPORT, 'from streaming import event_stream, event_stream_all  # 3e\n'),
                ("PLACEHOLDER_APPEND", RUN_ALL)], [],
               [("PLACEHOLDER_APPEND", EVENT_STREAM_ALL)]),
        "3f": ("after run 2: offsets/5, offsets/6, commits/5 and ls commits/; after the restart offsets/7", MOD,
               [(SV_CRASH, SV_CRASH + '            _show("offsets/5"); _show("offsets/6"); _show("commits/5"); _show("commits")  # 3f\n'),
                (AFTER_RESTART, AFTER_RESTART + '            _show("offsets/7")  # 3f\n'),
                ('        clock = [time.time() - 900]\n', OFFSETS_PRINT + '        clock = [time.time() - 900]\n')], [], [], []),
        "3g": ('the restart (Q-L3) with WATERMARK = "3 hours"; the replay stays on two hours', MOD,
               [(Q_L3, '            prog3, err3 = run_hourly(spark, incoming, ck, write_updates(resolved), delay="3 hours")  # 3g\n')],
               RUN_PARAMS, [], []),
        "3h": ('the restart (Q-L3) with the deduplication key changed to ["event_id"]', MOD,
               [(Q_L3, '            prog3, err3 = run_hourly(spark, incoming, ck, write_updates(resolved), dedup=et.deduplicated_eid)  # 3h\n')],
               RUN_PARAMS, [("PLACEHOLDER_APPEND", DEDUP_EID)], []),
        "seeit": ("Section 30.7: stop after A1 (the checkpoint between run 2 and run 3)", MOD,
                  [(SV_CRASH, SV_CRASH + '            print("SEEIT stopped after A1")  # Section 30.7\n'
                                         '            return 0\n')], [], [], []),
        "n1": ("ex01 n1: the crash left armed for Q-L3", MOD,
               [(Q_L3, '            prog3, err3 = run_hourly(spark, incoming, ck, crash_after_write(write_updates(resolved)))  # n1\n')],
               [], [], []),
        "n2": ("ex01 n2: the replay writes into the live log, with an append writer in both", MOD,
               [(Q_R, '            prog_r, err_r = run_hourly(spark, replay_in, ck_replay, write_updates(resolved))  # n2\n')],
               [], [(WRITE_REF, WRITE_APPEND.replace("))\n", "))  # n2\n"))], []),
        "n3": ("ex01 n3: the restart uses a new checkpoint checkpoints/hourly2/", MOD,
               [(Q_L3, '            prog3, err3 = run_hourly(spark, incoming, os.path.join(resolved, "checkpoints", "hourly2"),'
                       ' write_updates(resolved))  # n3\n')], [], [], []),
        "ex02-n1": ("ex02 n1: keep the append; the A2 read-back drops exact duplicate rows (distinct)", EX02_MOD,
                    [(RAW, RAW + '        if log_df is not None:  # ex02 n1: the log read back with distinct()\n'
                                 '            log_df = log_df.distinct()\n'
                                 '            log_final_rows = log_df.collect()\n')], [], [], []),
        "ex02-n2": ("ex02 n2: keep the append; delete checkpoints/hourly/ before the restart", EX02_MOD,
                    [(GROUP_L3, '            shutil.rmtree(ck)  # ex02 n2: the checkpoint deleted before the restart\n'
                                + GROUP_L3)], [], [], []),
        "ex02-n3": ('ex02 n3: mode("overwrite").partitionBy("batch_id") with the session default (static)', EX02_MOD,
                    [], [], [('.write.mode("append").partitionBy("batch_id")', '.write.mode("overwrite").partitionBy("batch_id")')], []),
    }


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply_edits(src, edits, label):
    with open(src, encoding="utf-8") as fh:
        text = fh.read()
    out = text
    for old, new in edits:
        if old == "PLACEHOLDER_APPEND":
            out = out + new
            continue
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
        sys.stderr.write("usage: ch30_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, mod, app_edits, rec_edits, et_edits, st_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    here = 'os.path.join("labs", "ch30", "scratch", "%s")' % name
    app_edits = [(DIR_REF, 'STREAM_DIR = %s  # scratch copy\n' % here), (ET_REF, 'EVENTTIME_DIR = %s  # scratch copy\n' % here),
                 (OUT_REF, 'OUT_BASE = os.path.join("output", "ch30", "scratch", "%s")  # scratch output\n' % name)
                 ] + [(OUT_REF if o == OUT_REF else o, n) for o, n in app_edits if o != OUT_REF] + [(CENSUS, LIVE_AFTER + CENSUS)]
    if any(o == OUT_REF for o, _ in table[name][2]):  # 3c adds constants after OUT_BASE
        extra = [n for o, n in table[name][2] if o == OUT_REF][0][len(OUT_REF):]
        app_edits[2] = (OUT_REF, app_edits[2][1] + extra)
    results = [(APP, "healix_recovery.py") + apply_edits(APP, app_edits, name),
               (REC, "recovery.py") + apply_edits(REC, rec_edits, name),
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
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, "healix_recovery.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
