"""Chapter 28 scratch copies (Section 28.6 3a-3g; ex01 n1-n3; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch28/scratch/<name>/
holding a copy of the application and of the module it imports (the application's STREAM_DIR points there),
and writes under output/ch28/scratch/<name>/<mode>/ (Section 28.6). Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1). Every scratch application also prints its counts
table after each run (SCRATCH COUNTS lines), so the derived tables can be compared row by row. The unified diff and
the SHA-256 of every written file are printed.

    python tools/ch28_scratch.py <variant>
    python labs/ch28/scratch/<variant>/healix_stream.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch28")
APP, MOD = os.path.join(L, "healix_stream.py"), os.path.join(L, "streaming.py")
EX02_APP = os.path.join(L, "ex02", "healix_stream.py")
DIR_REF = 'STREAM_DIR = os.path.join("labs", "ch28")\n'
OUT_REF = 'OUT_BASE = os.path.join("output", "ch28")\n'
AFTER1 = '        land1, counts1, current1, a1, _cb1, sch1 = after_run(1, "A1", run1_files)\n'
AFTER2 = '        land2, counts2, current2, a5, cur_batch, sch2 = after_run(2, "A5", outbox)\n'
COUNTS_PRINT = '        print("SCRATCH COUNTS RUN %%d %%s" %% (%d, [list(c) for c in counts%d]))  # scratch\n'
DROP2 = '        drop(run2_files, 2)\n'
QL2 = '        f_l2 = run_query("Q-L2", start_landing)\n'
QC2 = '        f_c2 = run_query("Q-C2", start_current)\n'
MAXFILES = '            .option("maxFilesPerTrigger", 1)\n'
SCHEMA = '            .schema(EVENT_SCHEMA)\n'
STRUCT = '    latest = F.max(F.struct("event_time_utc", "source_sequence", "status", "facility_code"))\n'
COUNTS_WRITE = ('        status_counts(spark.read.parquet(f"{out}/current")).write.mode("overwrite")'
                '.parquet(f"{out}/counts")\n')
WRITE_BODY = ('        batch_df.write.mode("overwrite").parquet(f"{out}/current")\n' + COUNTS_WRITE)
MUT_BRANCH = '    if mode == "mutation":\n        found = '
BAD_BRANCH = '    if bad or dup:\n'
UPDATE = '                 .outputMode("update").foreachBatch(write_current(resolved))\n'
MERGE = """        import shutil
        cur, nxt = f"{out}/current", f"{out}/current.next"
        if os.path.isdir(cur):  # ex02 n3: merge the batch's rows into current/, written to a new path, then swapped in
            old = spark.read.parquet(cur)
            merged = old.join(batch_df.select("appointment_id"), "appointment_id", "left_anti").unionByName(batch_df)
        else:
            merged = batch_df
        merged.write.mode("overwrite").parquet(nxt)
        if os.path.isdir(cur):
            shutil.rmtree(cur)
        os.rename(nxt, cur)
""" + COUNTS_WRITE


def variants():
    """name -> (what it shows, base application, app edits, module edits)."""
    return {
        "3a": ("event_stream without maxFilesPerTrigger", APP, [], [(MAXFILES, "            # 3a: no maxFilesPerTrigger\n")]),
        "3b": ("spark.sql.shuffle.partitions set to 8 before run 2", APP,
               [(DROP2, '        spark.conf.set("spark.sql.shuffle.partitions", "8")  # 3b\n' + DROP2),
                (QC2, QC2 + '        print("3b session spark.sql.shuffle.partitions after run 2 = %s" % '
                            'spark.conf.get("spark.sql.shuffle.partitions"))\n')], []),
        "3c": ("events-02.json dropped again under the same name before events-04 and -05", APP,
               [(DROP2, '        drop([EV(2)] + run2_files, 2)  # 3c\n')], []),
        "3d": ("the mutation files streamed (G1's stop removed)", APP,
               [(MUT_BRANCH, '    if mode == "mutation" and False:  # 3d: G1 does not stop; the mutation files are streamed\n'
                             '        found = '),
                (BAD_BRANCH, '    if (bad or dup) and mode != "mutation":  # 3d\n'),
                (AFTER2, AFTER2 + '        print("3d LANDING NULL CLINIC %d" % spark.read.schema(EVENT_SCHEMA).parquet(landing)'
                                  '.where(F.col("facility_code").isNull()).count())\n')], []),
        "3e": ("a copy of events-04.json named events-04-again.json dropped after events-05", APP,
               [(DROP2, '        _copy_dir = os.path.join(resolved, "_3e")  # 3e: the renamed copy, outside incoming/\n'
                        '        os.makedirs(_copy_dir)\n'
                        '        _copy = os.path.join(_copy_dir, "events-04-again.json")\n'
                        '        shutil.copyfile(EV(4), _copy)\n'
                        '        drop(run2_files + [_copy], 2)  # 3e\n')], []),
        "3f": ("event_stream without .schema(EVENT_SCHEMA)", APP, [], [(SCHEMA, "            # 3f: no schema\n")]),
        "3g": ("after run 2: Q-C2's lastProgress and both run-2 queries' explain()", APP,
               [(QL2, '        f_l2 = run_query("Q-L2", start_landing, capture_plan=True)  # 3g\n'),
                (QC2, '        f_c2 = run_query("Q-C2", start_current, capture_plan=True)  # 3g\n'
                      '        print("3g LASTPROGRESS Q-C2: %s" % json.dumps(progress["Q-C2"][-1] if progress["Q-C2"] else None,'
                      ' sort_keys=True, default=str))\n'
                      '        for _lb in ("Q-L2", "Q-C2"):\n'
                      '            print("3g PLAN %s restore=%s save=%s" % (_lb, "StateStoreRestore" in plans.get(_lb, ""),'
                      ' "StateStoreSave" in plans.get(_lb, "")))\n'
                      '            for _ln in plans.get(_lb, "").splitlines():\n'
                      '                print("3g   | " + _ln)\n')], []),
        "n1": ("write_current appends counts/ (current/ still overwritten)", APP, [],
               [(COUNTS_WRITE, COUNTS_WRITE.replace('mode("overwrite")', 'mode("append")').replace("\n", "  # n1\n"))]),
        "n2": ("current_status with status first in the struct", APP, [],
               [(STRUCT, '    latest = F.max(F.struct("status", "event_time_utc", "source_sequence", "facility_code"))  # n2\n')]),
        "n3": ("run 2 starts C on a new checkpoint directory", APP,
               [(QC2, '        ck_current_run1 = ck_current\n'
                      '        ck_current = ck_current + "-new"  # n3: Q-C2 on a new, empty checkpoint\n'
                      + QC2 + '        ck_current = ck_current_run1  # C2 still reads the run-1 checkpoint\n')], []),
        "ex02-n1": ("the ex02 starter with append mode for C", EX02_APP,
                    [(UPDATE, UPDATE.replace('"update"', '"append"').replace("\n", "  # ex02 n1\n"))], []),
        "ex02-n2": ("update mode; write_current appends each batch's counts from batch_df", EX02_APP, [],
                    [(WRITE_BODY, '        batch_df.write.mode("overwrite").parquet(f"{out}/current")\n'
                                  '        status_counts(batch_df).write.mode("append").parquet(f"{out}/counts")  # ex02 n2\n')]),
        "ex02-n3": ("update mode; write_current merges the batch into current/ (new path, then swap)", EX02_APP, [],
                    [(WRITE_BODY, MERGE)]),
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
        sys.stderr.write("usage: ch28_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF, 'STREAM_DIR = os.path.join("labs", "ch28", "scratch", "%s")  # scratch copy\n' % name),
                 (OUT_REF, 'OUT_BASE = os.path.join("output", "ch28", "scratch", "%s")  # scratch output\n' % name),
                 (AFTER1, AFTER1 + COUNTS_PRINT % (1, 1)), (AFTER2, AFTER2 + COUNTS_PRINT % (2, 2))] + app_edits
    results = [(app, "healix_stream.py") + apply_edits(app, app_edits, name),
               (MOD, "streaming.py") + apply_edits(MOD, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_stream.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
