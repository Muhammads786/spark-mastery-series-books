"""Chapter 15 scratch copies (Section 15.6 3a-3e and the 3d frame-only variant; ex02 n1, n2; 3f is a
separate script).

The verified files are never edited. Each variant is written to its own
directory labs/ch15/scratch/<name>/ holding a copy of the application and of
the windows module it imports (the directory of the application comes first on
sys.path; the Chapter 11 reader and Chapter 12 derive are imported unchanged
from labs/ch11 and labs/ch12). Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1). The unified diff
and the SHA-256 of every written file are printed.

Genuine runs: 3a-3e (from the reference windows.py), ex02-n1 and ex02-n2 (from the
colleague's windows_colleague.py, written as windows_fixed.py beside the fixed
application copy). Recorded only: 3d-frame-only (the chapter's recorded variant:
the rowsBetween frame kept, the orderBy dropped; the running sums are in no defined
order and are recorded, not checked).

    python tools/ch15_scratch.py <variant>
    python labs/ch15/scratch/<variant>/healix_windows[_fixed].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch15")
APP = os.path.join(L, "healix_windows.py")
WINDOWS = os.path.join(L, "windows.py")
COLLEAGUE = os.path.join(L, "starter", "windows_colleague.py")
FIXED_APP = os.path.join(L, "healix_windows_fixed.py")

ORDER = '        F.col("status_changed_at_utc").desc(), F.col("source_sequence").desc())\n'
RANK = '    ranked = deduped.withColumn("rk", F.rank().over(w))\n'
DEDUPE = "    return timed.dropDuplicates()\n"
RUNNING = ('    running = (Window.partitionBy("facility_key").orderBy("visit_date")\n'
           '               .rowsBetween(Window.unboundedPreceding, Window.currentRow))\n')
SELECT = '               .select("appointment_id", "status", "status_changed_at_utc", "source_sequence"))\n'
JOIN_BACK = ('    latest = deduped.groupBy("appointment_id").agg(\n'
             '        F.max("status_changed_at_utc").alias("status_changed_at_utc"))\n'
             '    current = (deduped.join(latest, on=["appointment_id", "status_changed_at_utc"], how="inner")\n')

GENUINE = "genuine run"
RECORDED = "recorded only (never checked)"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_windows.py", [])
    fixed_app = (FIXED_APP, "healix_windows_fixed.py", [])
    return {
        "3a": (GENUINE, app, (WINDOWS, "windows.py",
                              [(ORDER, '        F.col("status_changed_at_utc").desc())  # 3a: no sequence\n')])),
        "3b": (GENUINE, app, (WINDOWS, "windows.py",
                              [(RANK, '    ranked = deduped.withColumn("rk", F.row_number().over(w))  # 3b\n')])),
        "3c": (GENUINE, app, (WINDOWS, "windows.py", [(DEDUPE, "    return timed  # 3c: no dedupe\n")])),
        "3d": (GENUINE, app, (WINDOWS, "windows.py",
                              [(RUNNING, '    running = Window.partitionBy("facility_key")  # 3d: no orderBy, '
                                         'no frame\n')])),
        "3d-frame-only": (RECORDED, app, (WINDOWS, "windows.py",
                                          [(RUNNING, '    running = (Window.partitionBy("facility_key")  # 3d '
                                                     'variant: frame kept, no orderBy\n'
                                                     '               .rowsBetween(Window.unboundedPreceding, '
                                                     'Window.currentRow))\n')])),
        "3e": (GENUINE, app, (WINDOWS, "windows.py",
                              [(RUNNING, RUNNING.replace(".rowsBetween(", ".rangeBetween(")
                                .replace("currentRow))\n", "currentRow))  # 3e\n"))])),
        "ex02-n1": (GENUINE, fixed_app, (COLLEAGUE, "windows_fixed.py",
                                         [(SELECT, SELECT[:-2] + "\n"
                                                   '               .dropDuplicates(["appointment_id"]))  '
                                                   '# ex02 n1\n')])),
        "ex02-n2": (GENUINE, fixed_app, (COLLEAGUE, "windows_fixed.py",
                                         [(JOIN_BACK,
                                           '    latest = (deduped.groupBy("appointment_id")  # ex02 n2\n'
                                           '              .agg(F.max(F.struct("status_changed_at_utc", '
                                           '"source_sequence")).alias("m"))\n'
                                           '              .select("appointment_id", '
                                           'F.col("m.status_changed_at_utc").alias("status_changed_at_utc"),\n'
                                           '                      F.col("m.source_sequence").alias('
                                           '"source_sequence")))\n'
                                           '    current = (deduped.join(latest, on=["appointment_id", '
                                           '"status_changed_at_utc", "source_sequence"],\n'
                                           '                            how="inner")\n')])),
    }


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply(src, edits, label):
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
        sys.stderr.write("usage: ch15_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_name, app_edits), (m_src, m_name, m_edits) = table[name]
    out_dir = os.path.join(L, "scratch", name)
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith((".py", ".csv")):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    for src, fname, edits in ((app_src, app_name, app_edits), (m_src, m_name, m_edits)):
        before, after = apply(src, edits, name)
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, app_name))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
