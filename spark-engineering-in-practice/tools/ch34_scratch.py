"""Chapter 34 scratch copies (Section 34.6 and the exercises): copy the job to labs/ch34-scratch/<variant>/, apply
exact-once replacements, print the unified diff and every file's SHA-256, and write a scratch copy of the verification
application (with the reference tests, claims, DEFENCE.md and defect module beside it) whose LAB names the scratch folder.
The verified job, tests and verifier are never edited.
    python tools/ch34_scratch.py <variant>
    python tools/ch34_scratch.py make-starter     (the ex02 starter from the reference job; used once when the pack was built)
"""
import difflib
import hashlib
import os
import shutil
import sys

LAB = "labs/ch34"
JOB = LAB + "/capstone.py"
STARTER = LAB + "/ex02/capstone.py"
REF_LD = """    zones = facilities.select("facility_code", "timezone")
    return (df.join(zones, "facility_code", "left")
              .withColumn("local_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))))
              .drop("timezone"))
"""
UTC_LD = """    return df.withColumn("local_date", F.to_date("scheduled_start_utc"))
"""
SYDNEY_LD = """    zones = facilities.select("facility_code", "timezone")
    return (df.join(zones, "facility_code", "left")
              .withColumn("local_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.lit("Australia/Sydney"))))
              .drop("timezone"))
"""


def fixed_ld(hours_expr):
    return """    zones = facilities.select("facility_code", "timezone")
    hours = %s
    return (df.join(zones, "facility_code", "left")
              .withColumn("local_date", F.to_date((F.col("scheduled_start_utc").cast("long") + hours * 3600).cast("timestamp")))
              .drop("timezone"))
""" % hours_expr


FIXED_LD = fixed_ld('F.when(F.col("timezone") == "Australia/Sydney", 11).otherwise(10)')
TEN_LD = fixed_ld("F.lit(10)")
SWITCH_LD = fixed_ld('F.when((F.col("timezone") == "Australia/Sydney") & (F.to_date("scheduled_start_utc") < F.lit("2026-04-05").cast("date")), 11).otherwise(10)')
LATEST_REF = '    w = Window.partitionBy("appointment_id").orderBy(F.col("source_sequence").desc())\n'
LATEST_EXTRACTED = '    w = Window.partitionBy("appointment_id").orderBy(F.col("extracted_at_utc").desc(), F.col("source_sequence").desc())\n'
DROP_REF = """    n_lines = lines.count()
    valid, quarantine = validate(lines, facilities)
"""
DROP_BAD = """    valid, quarantine = validate(lines, facilities)
    quarantine = quarantine.limit(0)
    n_lines = valid.count()
"""
GRID_REF = """    weekly = (grid.join(counts, ["local_date", "facility_code", "status"], "left")
                  .fillna(0, ["appointments"]).select("local_date", "facility_code", "status", "appointments"))
"""
GRID_NONE = """    weekly = counts.select("local_date", "facility_code", "status", "appointments")
"""
RATE_REF = '    rate = F.round(F.col("did_not_attend").cast("decimal(10,0)") * 100 / den, 1).cast("decimal(4,1)")\n'
RATE_DOUBLE = '    rate = F.round(F.col("did_not_attend") * 100 / den, 1)\n'

# variant: (source job, [(old, new)])
VARIANTS = {
    "3a": (JOB, []),
    "3b": (JOB, [(LATEST_REF, LATEST_EXTRACTED)]),
    "3c": (JOB, [(REF_LD, UTC_LD)]),
    "3d": (JOB, [(REF_LD, SYDNEY_LD)]),
    "3e": (JOB, [(REF_LD, FIXED_LD)]),
    "3f": (JOB, [(GRID_REF, GRID_NONE)]),
    "3g": (JOB, [(RATE_REF, RATE_DOUBLE)]),
    "n1": (JOB, [(REF_LD, UTC_LD)]),
    "n2": (JOB, [(DROP_REF, DROP_BAD)]),
    "n3": (JOB, [(GRID_REF, GRID_NONE)]),
    "ex02-starter": (STARTER, []),
    "ex02-fix": (STARTER, [(FIXED_LD, REF_LD)]),
    "x2n1": (STARTER, [(FIXED_LD, TEN_LD)]),
    "x2n2": (STARTER, [(FIXED_LD, SWITCH_LD)]),
    "x2n3": (STARTER, [(FIXED_LD, SYDNEY_LD)]),
}


def sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def replace_once(path, old, new):
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    n = text.count(old)
    if n != 1:
        raise SystemExit("SCRATCH STOP: %s: expected exactly one match, found %d" % (path, n))
    new_text = text.replace(old, new)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(new_text)
    sys.stdout.writelines(difflib.unified_diff(text.splitlines(True), new_text.splitlines(True), path, path + " (scratch)"))


def make_starter():
    os.makedirs(os.path.dirname(STARTER), exist_ok=True)
    shutil.copyfile(JOB, STARTER)
    replace_once(STARTER, REF_LD, FIXED_LD)
    replace_once(STARTER, '"""Adds local_date (date): the clinic\'s own named zone, row by row."""', '"""Adds local_date (date)."""')
    print("STARTER %s sha256 %s" % (STARTER, sha(STARTER)))


def main(v):
    if v == "make-starter":
        return make_starter()
    if v not in VARIANTS:
        raise SystemExit("usage: python tools/ch34_scratch.py {make-starter,%s}" % ",".join(VARIANTS))
    src, edits = VARIANTS[v]
    dst = "labs/ch34-scratch/%s" % v
    if os.path.isdir(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    job = os.path.join(dst, "capstone.py")
    shutil.copyfile(src, job)
    print("copied %s to %s" % (src, job))
    for old, new in edits:
        replace_once(job, old, new)
    shutil.copytree(LAB + "/tests", dst + "/tests", ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
    for name in ("defects.py", "claims.json", "DEFENCE.md"):
        shutil.copyfile(os.path.join(LAB, name), os.path.join(dst, name))
    verifier = os.path.join(dst, "verify_capstone.py")
    shutil.copyfile(LAB + "/verify_capstone.py", verifier)
    replace_once(verifier, 'LAB = pathlib.Path("labs/ch34")', 'LAB = pathlib.Path("%s")' % dst)
    for p in (job, verifier):
        print("SCRATCH %s sha256 %s" % (p, sha(p)))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
