"""Chapter 19 scratch copies (Section 19.6 3c, 3d, 3g; ex01 n1-n6; ex02 n1-n4; 3a, 3b, 3e and 3f are the
separate script labs/ch19/format_scratch.py).

The verified files are never edited. Each variant is written to its own directory
labs/ch19/scratch/<name>/ holding a copy of the application and of the validate module it
imports (the directory of the application comes first on sys.path). Every scratch
application writes only under output/ch19/scratch/<dir>/ (3d: output/ch19/scratch/default/).
Every change is an exact text replacement that must match exactly once (otherwise the tool
refuses, exit 1). The unified diff and the SHA-256 of every written file are printed.
ex02 n1 and n3 change the clinic condition wherever the colleague wrote it (in `bad` and in the
`reason` chain). n4 and n5 also write output/ch19/scratch/drift.csv: the normal file with ",booking_channel"
appended to the header and ",web" to every record.

    python tools/ch19_scratch.py <variant>
    python labs/ch19/scratch/<variant>/healix_validate[_fixed].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch19")
APP = os.path.join(L, "healix_validate.py")
MOD = os.path.join(L, "validate.py")
COLLEAGUE = os.path.join(L, "starter", "validate_colleague.py")
FIXED_APP = os.path.join(L, "healix_validate_fixed.py")
DRIFT = os.path.join("output", "ch19", "scratch", "drift.csv")

OUTPUTS = 'OUTPUTS = {mode: os.path.join("output", "ch19", mode) for mode in INPUTS}\n'
NORMAL_IN = '    "normal": os.path.join(DATA, "appointments.csv"),\n'
G0_CALL = '        g0 = check_header(path)\n'
THRESHOLD = 'THRESHOLD_PCT = 5\n'
WRITE = 'df.coalesce(1).write.mode("overwrite").parquet(target))\n'
RULE3 = '        F.when(F.col("status").isNull() | ~F.col("status").isin(*STATUSES), F.lit("invalid_status")),\n'
RULE2 = '        F.when(ts.isNull(), F.lit("invalid_timestamp")),\n'
RULE4 = ('        F.when(F.col("facility_code").isNull() | (F.trim("facility_code") == ""), '
         'F.lit("missing_facility_code")),\n')
RETURN = '    return included, excluded, rejected\n'
RAW = '                            F.concat_ws(",", *[F.coalesce(F.col(f), F.lit("")) for f in FIELDS]))\n'
INCLUDED = """    included = (firsts.filter(F.col("facility_code") != "HX-TEST")
                .select(*[F.try_to_timestamp(F.col(f), F.lit(TS)).alias(f)
                          if f in ("scheduled_start_utc", "extracted_at_utc") else F.col(f) for f in FIELDS]))
"""
BAD = '    bad = malformed | ts_bad | status_bad | (F.col("facility_code") == "")\n'
WHEN4 = '              .when(F.col("facility_code") == "", F.lit("missing_facility_code")))\n'
PASSING = '    passing = classified.filter(~bad).select(*FIELDS, "raw_record")\n'
INC_FILTER = '    included = (firsts.filter(F.col("facility_code") != "HX-TEST")\n'

GENUINE = "genuine run"


def out_to(d):
    return (OUTPUTS, 'OUTPUTS = {mode: os.path.join("output", "ch19", "scratch", "%s", mode) for mode in INPUTS}'
                     '  # scratch\n' % d)


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    def app(d, *more):
        return (APP, "healix_validate.py", [out_to(d)] + list(more))

    def fixed(d, *more):
        return (FIXED_APP, "healix_validate_fixed.py", [out_to(d)] + list(more))
    ref = (MOD, "validate.py", [])
    drift_in = (NORMAL_IN, '    "normal": os.path.join("output", "ch19", "scratch", "drift.csv"),  # n4\n')
    return {
        "3c": (GENUINE, app("3c"), (MOD, "validate.py", [(THRESHOLD, 'THRESHOLD_PCT = 2  # 3c\n')])),
        "3d": (GENUINE, app("default", (WRITE, 'df.coalesce(1).write.parquet(target))  # 3d: default mode\n')), ref),
        "3g": (GENUINE, app("3g"), (MOD, "validate.py",
                                    [(RULE3, '        F.when(~F.col("status").isin(*STATUSES), F.lit("invalid_status")),'
                                             '  # 3g\n')])),
        "n1": (GENUINE, app("n1"), (MOD, "validate.py",
                                    [(RETURN, '    return included, excluded, rejected.filter(F.col("appointment_id") '
                                              '!= "A19-0050")  # n1\n')])),
        "n2": (GENUINE, app("n2"), (MOD, "validate.py",
                                    [(RAW, '                            F.concat_ws(",", *FIELDS))  # n2\n')])),
        "n3": (GENUINE, app("n3"), (MOD, "validate.py",
                                    [(RULE2 + RULE3 + RULE4, RULE4.rstrip("\n") + "  # n3: rule 4 second\n" + RULE3
                                      + RULE2.rstrip("\n") + "  # n3: rule 2 fourth\n")])),
        "n4": (GENUINE, app("n4", drift_in), ref),
        "n5": (GENUINE, app("n5", drift_in, (G0_CALL, '        g0 = None  # n5: G0 disabled\n')), ref),
        "n6": (GENUINE, app("n6"), (MOD, "validate.py",
                                    [(INCLUDED, '    included = firsts.filter(F.col("facility_code") != "HX-TEST")'
                                                '.select(*FIELDS)  # n6: strings kept\n')])),
        "ex02-n1": (GENUINE, fixed("ex02-n1"), (COLLEAGUE, "validate_fixed.py",
                                                [(BAD, BAD.replace('F.col("facility_code") == ""',
                                                                   'F.trim("facility_code") == ""').rstrip("\n")
                                                  + "  # ex02 n1\n"),
                                                 (WHEN4, WHEN4.replace('F.col("facility_code") == ""',
                                                                       'F.trim("facility_code") == ""').rstrip("\n")
                                                  + "  # ex02 n1\n")])),
        "ex02-n2": (GENUINE, fixed("ex02-n2"), (COLLEAGUE, "validate_fixed.py",
                                                [(PASSING, '    passing = classified.filter(~F.coalesce(bad, F.lit(False)))'
                                                           '.select(*FIELDS, "raw_record")  # ex02 n2\n')])),
        "ex02-n3": (GENUINE, fixed("ex02-n3"), (COLLEAGUE, "validate_fixed.py",
                                                [(BAD, '    bad = malformed | ts_bad | status_bad | (F.col("facility_code")'
                                                       '.isNull() | (F.trim("facility_code") == ""))  # ex02 n3\n'),
                                                 (WHEN4, '              .when(F.col("facility_code").isNull() | '
                                                         '(F.trim("facility_code") == ""), F.lit("missing_facility_code")))'
                                                         '  # ex02 n3\n')])),
        "ex02-n4": (GENUINE, fixed("ex02-n4"), (COLLEAGUE, "validate_fixed.py",
                                                [(PASSING, '    passing = classified.filter(~F.coalesce(bad, F.lit(False)))'
                                                           '.select(*FIELDS, "raw_record")  # ex02 n4\n'),
                                                 (INC_FILTER, '    included = (firsts.filter(F.col("facility_code")'
                                                              '.isNull() | (F.col("facility_code") != "HX-TEST"))'
                                                              '  # ex02 n4\n')])),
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


def write_drift():
    with open(os.path.join("data", "healix", "ch19", "appointments.csv"), encoding="utf-8") as fh:
        lines = fh.read().split("\n")[:-1]
    os.makedirs(os.path.dirname(DRIFT), exist_ok=True)
    text = lines[0] + ",booking_channel\n" + "".join(ln + ",web\n" for ln in lines[1:])
    write(DRIFT, text)
    print("drift.csv header: %s" % (lines[0] + ",booking_channel"))


def main(argv):
    table = variants()
    if len(argv) != 1 or argv[0] not in table:
        sys.stderr.write("usage: ch19_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_name, app_edits), (m_src, m_name, m_edits) = table[name]
    results = []
    for src, fname, edits in ((app_src, app_name, app_edits), (m_src, m_name, m_edits)):
        results.append((src, fname) + apply(src, edits, name))  # refuse before anything is written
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
    if name in ("n4", "n5"):
        write_drift()
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, app_name))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
