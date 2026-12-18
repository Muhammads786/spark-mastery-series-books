"""Chapter 34 planted defects (Section 34.4.4, X1). The verified pack's file; the learner never edits it.

    python labs/ch34/defects.py <d> <script> <args ...>     run the job's main with the defect in place
    python labs/ch34/defects.py <d> -m pytest <args ...>    run pytest with the defect in place

d1: `latest` orders by extracted_at_utc, then source_sequence.   d2: `local_dates` returns the UTC date.
d3: `local_dates` converts every clinic in Australia/Sydney.
The module `capstone` (the file beside this one, or <script>) is imported first and ONE function is replaced on the module
object before anything else runs (RA-8): `main` looks the name up at call time, and a test that does `import capstone` or
calls `capstone.latest` after the replacement gets the replacement.
"""
import importlib.util
import os
import sys

DEFECTS = ("d1", "d2", "d3")


def load(path):
    path = os.path.abspath(path)
    sys.path.insert(0, os.path.dirname(path))
    spec = importlib.util.spec_from_file_location("capstone", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["capstone"] = module
    spec.loader.exec_module(module)
    return module


def defect_d1(m):
    F, Window = m.F, m.Window

    def latest(versions):
        w = Window.partitionBy("appointment_id").orderBy(F.col("extracted_at_utc").desc(), F.col("source_sequence").desc())
        return versions.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")
    m.latest = latest


def defect_d2(m):
    F = m.F

    def local_dates(df, facilities):
        return df.withColumn("local_date", F.to_date("scheduled_start_utc"))
    m.local_dates = local_dates


def defect_d3(m):
    F = m.F

    def local_dates(df, facilities):
        return df.withColumn("local_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.lit("Australia/Sydney"))))
    m.local_dates = local_dates


def main(argv):
    if len(argv) < 2 or argv[0] not in DEFECTS:
        print("usage: defects.py {d1,d2,d3} <script> <args ...> | defects.py {d1,d2,d3} -m pytest <args ...>", file=sys.stderr)
        return 2
    d, rest = argv[0], argv[1:]
    here = os.path.dirname(os.path.abspath(__file__))
    if rest[0] == "-m":
        if len(rest) < 2 or rest[1] != "pytest":
            print("defects.py: only -m pytest is supported", file=sys.stderr)
            return 2
        module = load(os.path.join(here, "capstone.py"))
        globals()["defect_" + d](module)
        import pytest
        return int(pytest.main(rest[2:]))
    module = load(rest[0])
    globals()["defect_" + d](module)
    return module.main(rest[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
