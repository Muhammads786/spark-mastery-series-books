"""Chapter 12 scratch copies (Section 12.6 3a-3d; ex01 n1-n7; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own
directory labs/ch12/scratch/<name>/ holding a copy of the application and of
the derivations module it imports (the directory of the application comes first
on sys.path, so the copy is imported, not labs/ch12/derive.py; the Chapter 11
reader is imported unchanged from labs/ch11). Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1).
The unified diff and the SHA-256 of every written file are printed.

Genuine runs: n1 (3a), n2 (3b), n3 (3c), n4 (3d), n5, n6, ex02-n1..n3.
Edited-checker test (labelled CHECKER TEST): n7 (Q1 given an empty plan string).

    python tools/ch12_scratch.py <variant>
    python labs/ch12/scratch/<variant>/healix_derive.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch12")
APP = os.path.join(L, "healix_derive.py")
DERIVE = os.path.join(L, "derive.py")
STARTER_APP = os.path.join(L, "starter", "healix_derive_starter.py")
COLLEAGUE = os.path.join(L, "starter", "derive_colleague.py")
FIXED_APP = os.path.join(L, "healix_derive_fixed.py")
FIXED = os.path.join(L, "derive_fixed.py")

TRY = '        .withColumn("duration_min", F.col("duration_text").try_cast("int"))\n'
BAND = ('        .withColumn("fee_band",\n'
        '                    F.when(F.col("net_fee") < 60, "low")\n'
        '                    .when(F.col("net_fee") < 120, "standard")\n'
        '                    .otherwise("high"))\n')
AMT = '        .withColumn("discount_amt", F.coalesce(F.col("discount"), F.lit(0).cast("decimal(8,2)")))\n'
KEY = '        .withColumn("facility_key", F.upper(F.trim(F.col("facility_code"))))\n'
START = '    return (\n        clean\n'
NET_BAD = '        .withColumn("net_fee", F.col("gross_fee") - F.col("discount"))\n'
PLAN = "                plan_text = buf.getvalue()\n"

CHECKER = "CHECKER TEST (edits the checker's input, not Spark)"
GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_derive.py", [])
    ref = (DERIVE, "derive.py")
    return {
        "n1": (GENUINE, app, ref + ([(TRY, '        .withColumn("duration_min", F.col("duration_text").cast("int"))'
                                           '  # n1/3a: strict cast\n')],)),
        "n2": (GENUINE, app, ref + ([(BAND,
                                      '        .withColumn("fee_band", _band_udf(F.col("net_fee")))'
                                      '  # n2/3b: a Python UDF\n'),
                                     ("from pyspark.sql import functions as F\n",
                                      "from pyspark.sql import functions as F\n"
                                      "from pyspark.sql.types import StringType\n\n\n"
                                      "@F.udf(StringType())\n"
                                      "def _band_udf(net):  # n2/3b: same strings, evaluated in a Python worker\n"
                                      "    if net is None:\n"
                                      "        return \"high\"\n"
                                      "    return \"low\" if net < 60 else (\"standard\" if net < 120 else \"high\")\n")],)),
        "n3": (GENUINE, app, ref + ([(BAND, '        .withColumn("fee_band",  # n3/3c: branches swapped\n'
                                            '                    F.when(F.col("net_fee") < 120, "standard")\n'
                                            '                    .when(F.col("net_fee") < 60, "low")\n'
                                            '                    .otherwise("high"))\n')],)),
        "n4": (GENUINE, app, ref + ([(AMT, '        .withColumn("discount_amt", F.coalesce(F.col("discount"), F.lit(0)))'
                                           '  # n4/3d: int literal\n')],)),
        "n5": (GENUINE, app, ref + ([(START, '    clean = clean.fillna(0, subset=["discount"])  # n5: before deriving\n'
                                             + START)],)),
        "n6": (GENUINE, app, ref + ([(KEY, '        .withColumn("facility_key", F.upper(F.col("facility_code")))'
                                           '  # n6: no trim\n')],)),
        "n7": (CHECKER, (APP, "healix_derive.py", [(PLAN, '                plan_text = ""  # n7 checker test: '
                                                          'Q1 given an empty plan string\n')]), ref + ([],)),
        "ex02-n1": (GENUINE, (FIXED_APP, "healix_derive_fixed.py", []),
                    (COLLEAGUE, "derive_fixed.py",
                     [(START, '    clean = clean.fillna(0, subset=["discount"])  # ex02 n1: fillna on the input\n'
                              + START)])),
        "ex02-n2": (GENUINE, (FIXED_APP, "healix_derive_fixed.py", []),
                    (COLLEAGUE, "derive_fixed.py",
                     [(NET_BAD, '        .withColumn("net_fee", F.when(F.col("discount").isNull(), F.col("gross_fee"))\n'
                                '                    .otherwise(F.col("gross_fee") - F.col("discount")))'
                                '  # ex02 n2\n')])),
        "ex02-n3": (GENUINE, (FIXED_APP, "healix_derive_fixed.py", []),
                    (COLLEAGUE, "derive_fixed.py",
                     [(BAND, '        .withColumn("fee_band",  # ex02 n3: null -> low first, net unchanged\n'
                             '                    F.when(F.col("net_fee").isNull(), "low")\n'
                             '                    .when(F.col("net_fee") < 60, "low")\n'
                             '                    .when(F.col("net_fee") < 120, "standard")\n'
                             '                    .otherwise("high"))\n')])),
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
        sys.stderr.write("usage: ch12_scratch.py <%s>\n" % "|".join(sorted(table)))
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
