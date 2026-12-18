"""Documented deterministic command for Chapter 9 mutation M1 (Section 9.9, Self-verification step 3).

Copies data/healix/ch09/appointments.csv to output/ch09/mutation/appointments_m1.csv
with exactly one field changed: A8-59999 facility_code HX-PAR -> HX-CBD.
The script refuses (exit 1) unless exactly one line matches, and checks the
result against the frozen size and SHA-256 (the same bytes as Chapter 8's mutated file; B04 fixtures section 1).

    python data/healix/ch09/make_mutation_m1.py
"""
import hashlib
import os
import sys

SRC = os.path.join("data", "healix", "ch09", "appointments.csv")
DST = os.path.join("output", "ch09", "mutation", "appointments_m1.csv")
OLD = b"\nA8-59999,P8-59999,HX-PAR,"
NEW = b"\nA8-59999,P8-59999,HX-CBD,"
EXPECTED = (4465761, "02086fb97308aaaad67e3d8fa29e5d66324031be5d82f508fe59e1ebdacda227")


def main():
    with open(SRC, "rb") as fh:
        data = fh.read()
    hits = data.count(OLD)
    if hits != 1:
        print("MUTATION REFUSED: expected exactly 1 matching line, found %d" % hits)
        return 1
    out = data.replace(OLD, NEW, 1)
    os.makedirs(os.path.dirname(DST), exist_ok=True)
    with open(DST, "wb") as fh:
        fh.write(out)
    size, sha = len(out), hashlib.sha256(out).hexdigest()
    ok = (size, sha) == EXPECTED
    print("%s %s bytes=%d sha256=%s expected_bytes=%d expected_sha256=%s"
          % ("MATCH" if ok else "MISMATCH", DST, size, sha, EXPECTED[0], EXPECTED[1]))
    if not ok:
        print("FIXTURE MISMATCH: stop and report (report-before-change); nothing was changed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
