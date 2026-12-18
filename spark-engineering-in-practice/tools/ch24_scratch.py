"""Chapter 24 scratch copies (Section 24.6 3a-3g; ex01 n1-n3; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch24/scratch/<name>/
holding a copy of the application and of the module it imports (the application's SHUFFLES_DIR points there).
The Chapter 24 application writes no files. Every change is an exact text replacement that must match exactly
once (otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every written file are printed.

    python tools/ch24_scratch.py <variant>
    python labs/ch24/scratch/<variant>/healix_shuffles.py [--empty | --mutation] [--pause]
3d only, in a fresh process with 3 GB of driver memory (Section 24.6):
    PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" python labs/ch24/scratch/3d/healix_shuffles.py
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch24")
APP, MOD = os.path.join(L, "healix_shuffles.py"), os.path.join(L, "shuffles.py")
EX02_APP, EX02_MOD = os.path.join(L, "ex02", "healix_shuffles.py"), os.path.join(L, "ex02", "shuffles.py")
EX02_FIXED_MOD = os.path.join(L, "ex02", "fixed", "shuffles.py")
DIR_REF = {APP: 'SHUFFLES_DIR = os.path.join("labs", "ch24")\n',
           EX02_APP: 'SHUFFLES_DIR = os.path.join("labs", "ch24", "ex02")\n'}
PARTS = '             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))\n'
V0_PARTS = '"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4"}\n'
V0_BCAST = """        if str(settings["spark.sql.autoBroadcastJoinThreshold"]).strip() in ("-1", "-1b"):
            v0.append("spark.sql.autoBroadcastJoinThreshold=-1 expected not -1")
"""
U5 = '            checks.put("U5", "RECORDED", "bytes, spill and executor run time recorded, not judged")\n'
P1 = '        dfs = run("P1", lambda: {name: fn(extract) for name, fn in forms.items()})\n'
FILES = 'FILES = {"normal": EXTRACT, "empty": EMPTY, "mutation": TIE}\n'
STOP = '        stop = [c for c in ("R1", "R2", "T1") if checks.status(c) == "FAIL"]\n'
FOLLOW = '        print("FOLLOW-UPS %d (cancelled %d, did_not_attend %d)" % fu)\n'
JOBS = '    return sorted(execution.get("successJobIds") or [])\n'
ATTEMPTS = """    got = get_json("%s/stages/%d" % (base, stage_id))
    if not isinstance(got, list):
        raise RestMissing("/stages/%d is not a list" % stage_id)
    return got
"""
COUNT = '    return (extract.withColumn("appointments", F.count("*").over(by_patient))\n'
RN = '            .where(F.col("_rn") == 1)\n'
STRUCT = 'F.max(F.struct("scheduled_start_utc", "appointment_id", "status", "facility_code")).alias("_last"))\n'
STARTER_AGG = """    return (extract.groupBy("patient_id")
            .agg(F.count("*").alias("appointments"), F.max("appointment_id").alias("last_appointment_id"),
                 F.max("scheduled_start_utc").alias("last_start_utc"), F.max("status").alias("last_status"),
                 F.max("facility_code").alias("last_facility_code"))
            .select(*REPORT_COLUMNS))
"""
TASKLIST_200 = U5 + """            # 3a scratch: count A4's reduce tasks that read no record, from the task list (this count only)
            for j, job, by_stage in vols["A4"][2]:
                for sid, atts in sorted(by_stage.items()):
                    for a in atts:
                        if a.get("numTasks") == 200:
                            tl = get_json("%s/stages/%d/%d/taskList?offset=0&length=200" % (base, sid, a.get("attemptId", 0)))
                            empty = sum(1 for t in tl if ((t.get("taskMetrics") or {}).get("shuffleReadMetrics") or {}).get("recordsRead", 0) == 0)
                            print("SCRATCH 3a A4 stage %d: %d tasks listed, %d read no record" % (sid, len(tl), empty))
"""
TASKLIST_ATTEMPTS = ATTEMPTS.replace("    return got\n", """    for a in got:  # n3 scratch: totals from the default task-list page, not the stage object
        tl = get_json("%s/stages/%d/%d/taskList" % (base, stage_id, a.get("attemptId", 0)))
        m = [t.get("taskMetrics") or {} for t in (tl if isinstance(tl, list) else [])]
        a["inputRecords"] = sum((x.get("inputMetrics") or {}).get("recordsRead", 0) for x in m)
        a["shuffleWriteRecords"] = sum((x.get("shuffleWriteMetrics") or {}).get("recordsWritten", 0) for x in m)
        a["shuffleReadRecords"] = sum((x.get("shuffleReadMetrics") or {}).get("recordsRead", 0) for x in m)
        print("SCRATCH n3 stage %d attempt %s: %d tasks in the default page of %s" % (
            stage_id, a.get("attemptId"), len(m), a.get("numTasks")))
    return got
""")
A4_COLUMNS = FOLLOW + """        # ex02 scratch: which of A4's columns differ from A3's, A4's last statuses and A4's follow-ups (recorded)
        ref = {r[0]: r for r in rows["A3"]}
        for i, col in ((2, "last_appointment_id"), (3, "last_start_utc"), (4, "last_status"), (5, "last_facility_code")):
            print("SCRATCH A4 %s wrong in %d rows" % (col, sum(1 for r in rows["A4"] if r[0] in ref and r[i] != ref[r[0]][i])))
        print("SCRATCH A4 last statuses %s" % sorted(Counter(r[4] for r in rows["A4"]).items()))
        print("SCRATCH A4 FOLLOW-UPS %d (cancelled %d, did_not_attend %d)" % followups(raw["A4"]))
"""
THREE_G = """    return (extract.withColumn("appointments", F.lit(None).cast("bigint"))  # 3g: the count dropped
"""
FIRST_AGG = """    ordered = extract.orderBy(F.col("scheduled_start_utc").desc())  # ex02 n2: first() after an orderBy
    return (ordered.groupBy("patient_id")
            .agg(F.count("*").alias("appointments"), F.first("appointment_id").alias("last_appointment_id"),
                 F.first("scheduled_start_utc").alias("last_start_utc"), F.first("status").alias("last_status"),
                 F.first("facility_code").alias("last_facility_code"))
            .select(*REPORT_COLUMNS))
"""
TIE_NORMAL = [(FILES, 'FILES = {"normal": TIE, "empty": EMPTY, "mutation": TIE}  # 3f: the tie file in normal mode\n'),
              (STOP, '        stop = [c for c in ("R1", "R2") if checks.status(c) == "FAIL"]  # 3f: T1 does not stop\n')]
P200 = [(PARTS, '             .config("spark.sql.shuffle.partitions", "200")  # 3a\n'),
        (V0_PARTS, V0_PARTS.replace('"4"}', '"200"}  # 3a'))]


def variants():
    """name -> (what it shows, base application, app edits, base module, module edits)."""
    return {
        "3a": ("200 shuffle partitions (V0 expects 200 in this copy; Q2-Q4 still check 4)", APP,
               P200 + [(U5, TASKLIST_200)], MOD, []),
        "3b": ("maxPartitionBytes 65536", APP,
               [(PARTS, PARTS + '             .config("spark.sql.files.maxPartitionBytes", "65536")  # 3b\n')], MOD, []),
        "3c": ("the window form sorted by patient", APP,
               [(P1, P1 + '        dfs["window"] = dfs["window"].orderBy("patient_id")  # 3c\n')], MOD, []),
        "3d": ("window buffer thresholds 1 (internal settings; run with 3 GB of driver memory)", APP,
               [(PARTS, PARTS + '             .config("spark.sql.windowExec.buffer.in.memory.threshold", "1")  # 3d\n'
                 '             .config("spark.sql.windowExec.buffer.spill.threshold", "1")  # 3d\n')], MOD, []),
        "3e": ("broadcast off (V0 expects -1 in this copy)", APP,
               [(PARTS, PARTS + '             .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # 3e\n'),
                (V0_BCAST, "        # 3e: broadcast off is expected in this copy\n")], MOD, []),
        "3f": ("the mutation file in normal mode, T1's stop removed", APP, TIE_NORMAL, MOD, []),
        "3g": ("latest_by_window without the count", APP, [], MOD, [(COUNT, THREE_G)]),
        "n1": ("latest_by_window without the row-number filter", APP, [], MOD, [(RN, "")]),
        "n2": ("the census keeps only the last job of each execution", APP,
               [(JOBS, '    return sorted(execution.get("successJobIds") or [])[-1:]  # n2: the last job only\n')],
               MOD, []),
        "n3": ("stage totals from the default task-list page", APP, [(ATTEMPTS, TASKLIST_ATTEMPTS)], MOD, []),
        "n3-200": ("n3 under 3a (200 shuffle partitions)", APP, P200 + [(ATTEMPTS, TASKLIST_ATTEMPTS)], MOD, []),
        "ex02-a4": ("the ex02 starter with A4's wrong columns and follow-ups printed", EX02_APP,
                    [(FOLLOW, A4_COLUMNS)], EX02_MOD, []),
        "ex02-n1": ("max(struct(status, start, id, clinic)): the status first", EX02_APP, [(FOLLOW, A4_COLUMNS)],
                    EX02_FIXED_MOD, [(STRUCT, STRUCT.replace('"scheduled_start_utc", "appointment_id", "status"',
                                                             '"status", "scheduled_start_utc", "appointment_id"'))]),
        "ex02-n2": ("first() of each column after orderBy(start desc): not deterministic (record only)", EX02_APP,
                    [(FOLLOW, A4_COLUMNS)], EX02_MOD, [(STARTER_AGG, FIRST_AGG)]),
        "ex02-n3": ("the aggregate form replaced by the join-back form", EX02_APP, [(FOLLOW, A4_COLUMNS)], EX02_MOD,
                    [(STARTER_AGG, "    return latest_by_join(extract)  # ex02 n3: the join-back form\n")]),
        "ex02-n3-tie": ("ex02 n3 on the mutation file in normal mode, T1's stop removed (3f)", EX02_APP,
                        TIE_NORMAL + [(FOLLOW, A4_COLUMNS)], EX02_MOD,
                        [(STARTER_AGG, "    return latest_by_join(extract)  # ex02 n3: the join-back form\n")]),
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
        sys.stderr.write("usage: ch24_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF[app], 'SHUFFLES_DIR = os.path.join("labs", "ch24", "scratch", "%s")  # scratch copy\n'
                  % name)] + app_edits
    results = [(app, "healix_shuffles.py") + apply_edits(app, app_edits, name),
               (mod, "shuffles.py") + apply_edits(mod, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_shuffles.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
