"""Chapter 20 scratch copies (Section 20.6 3f; ex01 n1-n6; ex02 n1-n3). 3a, 3c, 3d, 3e and 3g are the separate
script labs/ch20/rerun_scratch.py; 3b is two normal runs of the accepted application.

The verified files are never edited. Each variant is written to its own directory labs/ch20/scratch/<name>/
holding a copy of the application and of the module it imports (the directory of the application comes first
on sys.path). Every scratch application writes only under output/ch20/scratch/<dir>/<mode>/. Every change is
an exact text replacement that must match exactly once (otherwise the tool refuses, exit 1). The unified diff
and the SHA-256 of every written file are printed. n4-rerun is n4 with the crash removed, on the same scratch
directory; 3f-ii uses the same directory as 3f-i (clear it between them for a fresh log). ex02-list is the
starter with a listing of batch_log/ printed after each night's A7 (ex02 learner task 1).

    python tools/ch20_scratch.py <variant>
    python labs/ch20/scratch/<variant>/healix_apply[_starter].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch20")
APP = os.path.join(L, "healix_apply.py")
MOD = os.path.join(L, "apply.py")
STARTER_APP = os.path.join(L, "starter", "healix_apply_starter.py")
COLLEAGUE = os.path.join(L, "starter", "apply_colleague.py")

OUT_REF = 'OUTPUT_ROOT = os.path.join("output", "ch20")\n'
OUT_STARTER = 'OUTPUT_ROOT = os.path.join("output", "ch20", "starter")  # ex02: the starter writes here\n'
SESSION = '        .config("spark.sql.session.timeZone", "UTC")\n'
LOG_WRITE = ('    log_row.coalesce(1).write.mode("overwrite").options(**options).partitionBy("batch_id")'
             '.parquet(log_dir)\n')
STATE_DIR = '    state_dir = lambda b: os.path.join(out_dir, "state", "as-of-%s" % b)  # noqa: E731\n'
AFTER_A6 = ('                print("WROTE %s %d rows, %d part files"\n'
            '                      % (target, r["a4"]["rows"], len(glob.glob(os.path.join(target, "part-*.parquet")))))\n')
BACKS = '        backs = {}\n'
A7 = ('                ok, _ = act("A7", lambda: write_log_row(log_row, log_dir, LOG_WRITE_OPTIONS), b)\n'
      '                if not ok:\n'
      '                    break\n'
      '                print("WROTE %s" % os.path.join(log_dir, "batch_id=%s" % b))\n')
S7 = '            # S7 A9 the log; A10 the replay; A11 named bookings and the profile -----------------\n'
LOGOPT = 'LOG_WRITE_OPTIONS = {"partitionOverwriteMode": "dynamic"}\n'
CHAIN = ('    outcome = (F.when(F.col("c.appointment_id").isNull(), "inserted")\n'
         '               .when(F.col("d.source_sequence") > F.col("c.source_sequence"), "updated")\n'
         '               .when(F.col("d.source_sequence") < F.col("c.source_sequence"), "stale")\n'
         '               .when(same, "unchanged")\n'
         '               .otherwise("conflict"))\n')
TAIL = '               .when(same, "unchanged")\n               .otherwise("conflict"))\n'
GATE_CONFLICT = ('    if counts["conflict"]:\n'
                 '        reasons.append("conflict %d (%s)" % (counts["conflict"], ", ".join(counts.get("conflict_ids", ()))))\n')

GENUINE = "genuine run"


def session(value, tag):
    return (SESSION, SESSION + '        .config("spark.sql.sources.partitionOverwriteMode", "%s")  # %s\n' % (value, tag))


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    def app(d, *more):
        return (APP, "healix_apply.py",
                [(OUT_REF, 'OUTPUT_ROOT = os.path.join("output", "ch20", "scratch", "%s")  # scratch\n' % d)]
                + list(more))

    def starter(d, *more):
        return (STARTER_APP, "healix_apply_starter.py",
                [(OUT_STARTER, 'OUTPUT_ROOT = os.path.join("output", "ch20", "scratch", "%s")  # scratch\n' % d)]
                + list(more))
    ref = (MOD, "apply.py", [])
    colleague = (COLLEAGUE, "apply_colleague.py", [])
    append = (LOG_WRITE, '    log_row.coalesce(1).write.mode("append").partitionBy("batch_id").parquet(log_dir)'
                         '  # append\n')
    return {
        "3f-i": (GENUINE, app("session", session("dynamic", "3f(i)")),
                 (MOD, "apply.py", [(LOGOPT, "LOG_WRITE_OPTIONS = {}  # 3f(i)\n")])),
        "3f-ii": (GENUINE, app("session", session("static", "3f(ii)")), ref),
        "n1": (GENUINE, app("n1", append), ref),
        "n2": (GENUINE, app("n2"), (MOD, "apply.py", [(CHAIN, (
            '    outcome = (F.when(F.col("c.appointment_id").isNull(), "inserted")  # n2: the extract always wins\n'
            '               .when(same, "unchanged")\n'
            '               .otherwise("updated"))\n'))])),
        "n3": (GENUINE, app("n3", (STATE_DIR, '    state_dir = lambda b: os.path.join(out_dir, "state", "current")'
                                              '  # noqa: E731  # n3: one state path\n')), ref),
        "n4": (GENUINE, app("n4", (AFTER_A6, AFTER_A6 + '                if b == "2026-03-07":\n'
                                                        '                    sys.exit(1)  # n4: the crash, straight '
                                                        'after A6\n')), ref),
        "n4-rerun": (GENUINE, app("n4"), ref),
        "n5": (GENUINE, app("n5"), (MOD, "apply.py", [(GATE_CONFLICT, "    # n5: the conflict rule removed from "
                                                                       "the gate\n")])),
        "n6": (GENUINE, app("n6"), (MOD, "apply.py", [(TAIL, '               .otherwise("unchanged"))  # n6: only '
                                                             'source_sequence compared\n')])),
        "ex02-list": (GENUINE, starter("ex02-list", (A7, A7 + '                print("LISTING batch_log after %s: %s"'
                                                                   ' % (b, ", ".join(sorted(os.listdir(log_dir)))))'
                                                                   '  # ex02: the listing after A7\n')), colleague),
        "ex02-n1": (GENUINE, starter("ex02-n1", session("dynamic", "ex02 n1")), colleague),
        "ex02-n2": (GENUINE, starter("ex02-n2", append), colleague),
        "ex02-n3": (GENUINE, starter("ex02-n3",
                                     (BACKS, BACKS + "        log_rows = []  # ex02 n3: the run's log rows, written "
                                                     "once at the end\n"),
                                     (A7, "                log_rows.append(log_row)  # ex02 n3: no per-night write\n"),
                                     (S7, '            if log_rows and not failed:  # ex02 n3: every row once, '
                                          'overwrite, no partitionBy\n'
                                          '                from functools import reduce\n'
                                          '                ok, _ = act("A7", lambda: reduce(lambda x, y: '
                                          'x.unionByName(y), log_rows)\n'
                                          '                            .coalesce(1).write.mode("overwrite")'
                                          '.parquet(log_dir))\n'
                                          '                if ok:\n'
                                          '                    print("WROTE %s (%d rows, not partitioned)" % '
                                          '(log_dir, len(log_rows)))\n' + S7)), colleague),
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
        sys.stderr.write("usage: ch20_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_name, app_edits), (m_src, m_name, m_edits) = table[name]
    results = []
    for src, fname, edits in ((app_src, app_name, app_edits), (m_src, m_name, m_edits)):
        results.append((src, fname) + apply_edits(src, edits, name))  # refuse before anything is written
    out_dir = os.path.join(L, "scratch", name)
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, app_name))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
