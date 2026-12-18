"""Chapter 21 scratch copies (ex01 n1-n5; ex02 n1-n3). Section 21.6 3a-3g are labs/ch21/scratch_modify.py.

The verified files are never edited. Each variant is written to its own directory labs/ch21/scratch/<name>/
holding a copy of the application and of the module it imports (the application's TABLE_DIR points there).
Every scratch application writes only under output/ch21/scratch/<name>/<mode>/. Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1). The unified diff and the
SHA-256 of every written file are printed. ex02-n3 is the fixed module run on a copy of the starter's table
as its first normal run left it (copied by the notebook to output/ch21/scratch/ex02-n3/normal/).

    python tools/ch21_scratch.py <variant>
    python labs/ch21/scratch/<variant>/healix_table.py [--empty | --mutation | --recover]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch21")
APP = os.path.join(L, "healix_table.py")
MOD = os.path.join(L, "table.py")
COLLEAGUE = os.path.join(L, "starter", "table_colleague.py")
TABLE_REF = 'TABLE_DIR, TABLE_MODULE = os.path.join("labs", "ch21"), "table"  # the module this application imports\n'
OUT_REF = 'OUTPUT_ROOT = os.path.join("output", "ch21")\n'
PREPARE = ('    w = Window.partitionBy("appointment_id")\n'
           '    lines = delta.groupBy(*FIELDS).agg(F.count("*").alias("copies"))\n')
REPORT_DATE = '    report_date = F.to_date(F.from_utc_timestamp("scheduled_start_utc", CLINIC_TZ))\n'
FULL_JOIN = '         .join(summary(after).withColumnRenamed("n", "new_count"), keys, "full"))\n'
GATE_CONFLICT = '    if counts["conflict"]:\n'
DRILL = '                    target = w - 1\n'
MERGE_COL = '            .whenMatchedUpdateAll()\n'
POST = '    reasons = []\n    metrics = a5["operationMetrics"] or {}\n'

GENUINE = "genuine run"


def variants():
    """name -> (kind, (app edits), (module source, module name, module edits))."""
    def app(d, *more):
        return [(OUT_REF, 'OUTPUT_ROOT = os.path.join("output", "ch21", "scratch", "%s")  # scratch\n' % d)] + list(more)
    ref, colleague = (MOD, "table.py", []), (COLLEAGUE, "table_colleague.py", [])
    return {
        "n1": (GENUINE, app("n1"), (MOD, "table.py", [(PREPARE, PREPARE.replace(
            '    lines = delta.groupBy(*FIELDS).agg(F.count("*").alias("copies"))\n',
            '    return delta.withColumn("copies", F.lit(1)).withColumn("in_extract", F.lit(None).cast("string"))'
            '  # n1: every line, no prepare\n'))])),
        "n2": (GENUINE, app("n2"), (MOD, "table.py", [(REPORT_DATE, '    report_date = F.to_date("scheduled_start_utc")'
                                                                    '  # n2: the UTC date\n')])),
        "n3": (GENUINE, app("n3"), (MOD, "table.py", [(FULL_JOIN, FULL_JOIN.replace('"full"', '"inner"')
                                                       .replace("\n", "  # n3: inner join\n"))])),
        "n4": (GENUINE, app("n4"), (MOD, "table.py", [(GATE_CONFLICT, '    if counts.get("classify_conflict"):'
                                                                      '  # n4: only classify\'s conflicts\n')])),
        "n5": (GENUINE, app("n5", (DRILL, '                    target = w  # n5: the withdrawn version itself\n')),
               ref),
        "ex02-n1": (GENUINE, app("ex02-n1"), (COLLEAGUE, "table_colleague.py", [(MERGE_COL, (
            '            .whenMatchedUpdateAll(condition="s.source_sequence >= t.source_sequence")  # ex02 n1\n'))])),
        "ex02-n2": (GENUINE, app("ex02-n2"), (COLLEAGUE, "table_colleague.py", [(POST, (
            '    return []  # ex02 n2: the check silenced\n' + POST))])),
        "ex02-n3": (GENUINE, app("ex02-n3"), (MOD, "table.py", [])),
        "colleague": (GENUINE, app("colleague"), colleague),
        "see": ("the reference, unchanged, on a fresh directory for the W2-CH21-B4 --pause capture", app("see"), ref),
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
        sys.stderr.write("usage: ch21_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, app_edits, (m_src, m_name, m_edits) = table[name]
    out_dir = os.path.join(L, "scratch", name)
    mod_name = m_name[:-3]
    app_edits = app_edits + [(TABLE_REF, 'TABLE_DIR, TABLE_MODULE = os.path.join("labs", "ch21", "scratch", "%s"), '
                                         '"%s"  # scratch copy\n' % (name, mod_name))]
    results = [(APP, "healix_table.py") + apply_edits(APP, app_edits, name),
               (m_src, m_name) + apply_edits(m_src, m_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation | --recover]" % os.path.join(out_dir, "healix_table.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
