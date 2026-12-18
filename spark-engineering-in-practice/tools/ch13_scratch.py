"""Chapter 13 scratch copies (Section 13.6 3a, 3c, 3d; ex01 n1-n6; ex02 n1-n3; 3b is rollup_scratch.py).

The verified files are never edited. Each variant is written to its own
directory labs/ch13/scratch/<name>/ holding a copy of the application and of
the aggregations module it imports (the directory of the application comes
first on sys.path; the Chapter 11 reader and Chapter 12 derive are imported
unchanged from labs/ch11 and labs/ch12). Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1).
The unified diff and the SHA-256 of every written file are printed.

Genuine runs: n1 (3a), n2 (3c), n3 (3d), n4, ex02-n1..n3.
Edited-checker tests (labelled CHECKER TEST): n5 (G4 given week patients = the
sum of group patients), n6 (E1 given A5 sums of 0; run with --empty).

    python tools/ch13_scratch.py <variant>
    python labs/ch13/scratch/<variant>/healix_charges_summary.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch13")
APP = os.path.join(L, "healix_charges_summary.py")
SUMMARY = os.path.join(L, "summary.py")
STARTER_APP = os.path.join(L, "starter", "healix_charges_summary_starter.py")
COLLEAGUE = os.path.join(L, "starter", "summary_colleague.py")
FIXED_APP = os.path.join(L, "healix_charges_summary_fixed.py")

VISITS = ('        .groupBy("facility_key", "payer")\n'
          '        .agg(\n'
          '            F.count(F.lit(1)).alias("visits"),\n')
AVG = '            F.avg("duration_min").alias("avg_duration"),\n        )\n    )\n'
NET = ('            F.sum("net_fee").alias("net"),\n'
       '            F.sum("duration_min").alias("duration_sum"),\n')
RAW = ('        .filter(F.col("is_billable"))\n'
       '        .groupBy(F.col("facility_code").alias("facility_key"), "payer")\n')
WEEK = "                        week = rows[0].asDict()\n"

CHECKER = "CHECKER TEST (edits the checker's input, not Spark)"
GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_charges_summary.py", [])
    ref = (SUMMARY, "summary.py")
    return {
        "n1": (GENUINE, app, ref + ([(VISITS, '        .groupBy("facility_key", "payer")\n'
                                              '        .agg(\n'
                                              '            F.count("discount").alias("visits"),  # n1/3a\n')],)),
        "n2": (GENUINE, app, ref + ([(AVG, '            F.avg("duration_min").alias("avg_duration"),\n'
                                           '        )\n'
                                           '        .filter(F.col("visits") > 1000)  # n2/3c: a filter after grouping\n'
                                           '    )\n')],)),
        "n3": (GENUINE, app, ref + ([(AVG, '            (F.sum("duration_min") / F.count(F.lit(1))).alias("avg_duration"),'
                                           '  # n3/3d\n        )\n    )\n')],)),
        "n4": (GENUINE, app, ref + ([(NET, '            F.sum(F.col("net_fee").cast("double")).alias("net"),'
                                           '  # n4: money as double\n'
                                           '            F.sum("duration_min").alias("duration_sum"),\n')],)),
        "n5": (CHECKER, (APP, "healix_charges_summary.py",
                         [(WEEK, WEEK + '                        week["patients"] = sum(r["patients"] for r in summary_rows)'
                                        '  # n5 checker test\n')]), ref + ([],)),
        "n6": (CHECKER, (APP, "healix_charges_summary.py",
                         [(WEEK, WEEK + '                        week.update(gross=Decimal("0.00"), discount=Decimal("0.00"),'
                                        ' net=Decimal("0.00"), duration_sum=0)  # n6 checker test\n')]), ref + ([],)),
        "ex02-n1": (GENUINE, (FIXED_APP, "healix_charges_summary_fixed.py", []),
                    (COLLEAGUE, "summary_fixed.py",
                     [(RAW, '        .filter(F.col("is_billable"))\n'
                            '        .filter(F.col("facility_code").isin("HX-BLK", "HX-CBD", "HX-PAR"))  # ex02 n1\n'
                            '        .groupBy(F.col("facility_code").alias("facility_key"), "payer")\n')])),
        "ex02-n2": (GENUINE, (FIXED_APP, "healix_charges_summary_fixed.py", []),
                    (COLLEAGUE, "summary_fixed.py",
                     [(RAW, '        .filter(F.col("is_billable"))\n'
                            '        .groupBy(F.upper(F.col("facility_code")).alias("facility_key"), "payer")'
                            '  # ex02 n2: no trim\n')])),
        "ex02-n3": (GENUINE, (FIXED_APP, "healix_charges_summary_fixed.py", []),
                    (COLLEAGUE, "summary_fixed.py",
                     [(RAW, '        .filter(F.col("is_billable"))\n'
                            '        .groupBy(F.upper(F.trim(F.col("facility_code"))).alias("facility_key"), "payer")'
                            '  # ex02 n3: re-normalised here\n')])),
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
        sys.stderr.write("usage: ch13_scratch.py <%s>\n" % "|".join(sorted(table)))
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
