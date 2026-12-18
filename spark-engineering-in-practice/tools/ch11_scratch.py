"""Chapter 11 scratch copies (Section 11.6 3a-3d; ex01 n1-n8; ex02 n1-n4).

The verified files are never edited. Each variant is written to its own
directory labs/ch11/scratch/<name>/ holding a copy of the application and of
the reader module it imports (the application imports the module beside it).
Every change is an exact text replacement that must match exactly once
(otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every
written file are printed.

Genuine runs: n1 (3a), n2 (3b), n3 (3c), n4 (3d), n5, n6, n8, ex02-n1..n4.
Edited-checker tests (labelled CHECKER TEST): n7 (an input copy without the
final newline). The classify checker test of n6 is tools/ch11_checker_tests.py.

    python tools/ch11_scratch.py <variant>
    python labs/ch11/scratch/<variant>/healix_visit_read.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch11")
APP = os.path.join(L, "healix_visit_read.py")
READER = os.path.join(L, "healix_reader.py")
STARTER_APP = os.path.join(L, "starter", "healix_visit_read_starter.py")
COLLEAGUE = os.path.join(L, "starter", "healix_reader_colleague.py")
FIXED_APP = os.path.join(L, "healix_visit_read_fixed.py")
FIXED = os.path.join(L, "healix_reader_fixed.py")

MODE = '    "mode": "PERMISSIVE",\n'
READ = "    return spark.read.schema(VISIT_SCHEMA).options(**READER_OPTIONS).csv(path)\n"
CACHE = "            parsed.cache()\n"
FEE = '    StructField("gross_fee", DecimalType(8, 2), True),\n'
CLASSIFY = ('    if len(fields) != 9:\n'
            '        return "field_count"\n'
            '    if not FEE_RE.fullmatch(fields[5]):\n'
            '        return "gross_fee"\n'
            '    if not DATE_RE.fullmatch(fields[3]):\n'
            '        return "visit_date"\n')
NORMAL_PATH = '    "normal": os.path.join(DATA, "visit-charges.csv"),\n'
SCHEMA_HEAD = 'VISIT_SCHEMA = StructType([\n    StructField("visit_id", StringType(), True),\n'
CORRUPT_LAST = '    StructField("status", StringType(), True),\n    StructField(CORRUPT, StringType(), True),\n])\n'
STATUS_LAST = '    StructField("status", StringType(), True),\n])\n'
SPLIT_START = '    if CORRUPT not in parsed.columns:\n        return parsed, parsed.limit(0)\n'
COLLEAGUE_SPLIT = ('    if CORRUPT not in parsed.columns:\n        return parsed, parsed.limit(0)\n'
                   '    clean = parsed.filter(F.col(CORRUPT).isNull()).drop(CORRUPT)\n'
                   '    quarantine = parsed.filter(F.col(CORRUPT).isNotNull()).select(CORRUPT)\n'
                   '    return clean, quarantine\n')
NO_NL = os.path.join(L, "scratch", "n7", "visit-charges-no-final-newline.csv")

CHECKER = "CHECKER TEST (edits the checker's input, not Spark)"
GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    ref = (READER, "healix_reader.py")
    return {
        "n1": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(MODE, '    "mode": "DROPMALFORMED",  # n1/3a\n')],)),
        "n2": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(MODE, '    "mode": "FAILFAST",  # n2/3b\n')],)),
        "n3": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(READ, '    return spark.read.options(**READER_OPTIONS).option("inferSchema", "true")'
                              '.csv(path)  # n3/3c: no schema\n')],)),
        "n4": (GENUINE, (APP, "healix_visit_read.py", [(CACHE, "            # n4/3d: parsed.cache() removed\n")]),
               ref + ([],)),
        "n5": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(FEE, '    StructField("gross_fee", DecimalType(), True),  # n5: precision 10, scale 0\n')],)),
        "n6": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(CLASSIFY, '    if not DATE_RE.fullmatch(fields[3]):  # n6: visit_date checked first\n'
                                  '        return "visit_date"\n'
                                  '    if len(fields) != 9:\n'
                                  '        return "field_count"\n'
                                  '    if not FEE_RE.fullmatch(fields[5]):\n'
                                  '        return "gross_fee"\n')],)),
        "n7": (CHECKER, (APP, "healix_visit_read.py",
                         [(NORMAL_PATH, '    "normal": %r,  # n7 checker test: no final newline\n' % NO_NL)]),
               ref + ([],)),
        "n8": (GENUINE, (APP, "healix_visit_read.py", []),
               ref + ([(READ, "    parsed = spark.read.schema(VISIT_SCHEMA).options(**READER_OPTIONS).csv(path)\n"
                              "    parsed.count()  # n8: an action inside the reader (breaks BR-3)\n"
                              "    return parsed\n")],)),
        "ex02-n1": (GENUINE, (STARTER_APP, "healix_visit_read_starter.py", []),
                    (COLLEAGUE, "healix_reader_colleague.py",
                     [(MODE, '    "mode": "DROPMALFORMED",  # ex02 n1: instead of the corrupt-record column\n')])),
        "ex02-n2": (GENUINE, (STARTER_APP, "healix_visit_read_starter.py", []),
                    (COLLEAGUE, "healix_reader_colleague.py",
                     [(COLLEAGUE_SPLIT,
                       '    # ex02 n2: quarantine built by filtering null fields; no raw line exists, so the\n'
                       '    # half-parsed row is re-joined (nulls as empty text) for classify()\n'
                       '    bad = (F.col("gross_fee").isNull() | F.col("visit_date").isNull()\n'
                       '           | F.col("status").isNull())\n'
                       '    clean = parsed.filter(~bad)\n'
                       '    quarantine = parsed.filter(bad).select(F.concat_ws(",", *[\n'
                       '        F.coalesce(F.col(c).cast("string"), F.lit("")) for c in parsed.columns])\n'
                       '        .alias(CORRUPT))\n'
                       '    return clean, quarantine\n')])),
        "ex02-n3": (GENUINE, (FIXED_APP, "healix_visit_read_fixed.py", []),
                    (FIXED, "healix_reader_fixed.py",
                     [(CORRUPT_LAST, STATUS_LAST),
                      (SCHEMA_HEAD, 'VISIT_SCHEMA = StructType([\n'
                                    '    StructField(CORRUPT, StringType(), True),  # ex02 n3: first, not last\n'
                                    '    StructField("visit_id", StringType(), True),\n')])),
        "ex02-n4": (GENUINE, (STARTER_APP, "healix_visit_read_starter.py", []),
                    (COLLEAGUE, "healix_reader_colleague.py",
                     [(STATUS_LAST, '    StructField("status", StringType(), True),\n'
                                    '    StructField(CORRUPT, StringType(), True),  # ex02 n4: schema fixed only\n'
                                    '])\n')])),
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
        sys.stderr.write("usage: ch11_scratch.py <%s>\n" % "|".join(sorted(table)))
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
    if name == "n7":
        with open(os.path.join("data", "healix", "ch11", "visit-charges.csv"), "rb") as fh:
            data = fh.read()
        with open(NO_NL, "wb") as fh:
            fh.write(data[:-1])
        print("wrote %s bytes=%d (the normal file without its final newline)" % (NO_NL, len(data) - 1))
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, app_name))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
