"""Chapter 8 fixture generator (Wave 2, S01; D-142 GA-15 / ESC-1 frozen rule).

Writes data/healix/ch08/appointments.csv, appointments_empty.csv and
facilities.csv exactly by the generation rule in Chapter 8 Section 8.3, then
checks each file's byte size and SHA-256 against the frozen values in
docs/review/CH8-v3-fixtures-and-derivations.md and CH8-v4-fixtures-addendum.md.

A mismatch is never repaired: the script prints MISMATCH and exits 1 so the
notebook stops (report-before-change). Run from the workspace root:

    python data/healix/ch08/generate_ch08.py
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta, timezone

OUT_DIR = os.path.join("data", "healix", "ch08")

HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,extracted_at_utc"
BASE = datetime(2026, 3, 15, 21, 0, 0, tzinfo=timezone.utc)
EXTRACTED = "2026-03-21T14:00:00Z"

FACILITIES = (
    "facility_code,facility_name,timezone\n"
    "HX-BLK,Healix Blacktown Clinic,Australia/Sydney\n"
    "HX-CBD,Healix City Clinic,Australia/Sydney\n"
    "HX-PAR,Healix Parramatta Clinic,Australia/Sydney\n"
)

EXPECTED = {
    "appointments.csv": (4465761, "c4d4bf2700d6588f8d8201cc6952326be24477b75b2289e3a3821268ec01d0a9"),
    "appointments_empty.csv": (84, "599adbf5ffabeec9ba63d55d649c800f294f520b31c29f96790ea3704ab6ca85"),
    "facilities.csv": (177, "d9d81c772b5562e0eb1836b59398242300d89695356d9ce70a31d6f1a4e04af5"),
}


def facility_for(i):
    if i % 10000 == 0:
        return ""
    r = i % 10
    if r <= 7:
        return "HX-CBD"
    if r == 8:
        return "HX-BLK"
    return "HX-PAR"


def line_for(i):
    d = ((i - 1) // 10) % 5
    m = ((i - 1) // 50) % 600
    start = (BASE + timedelta(days=d, minutes=m)).strftime("%Y-%m-%dT%H:%M:%SZ")
    status = "cancelled" if i % 7 == 0 else "booked"
    return "A8-%05d,P8-%05d,%s,%s,%s,%s" % (i, i, facility_for(i), start, status, EXTRACTED)


def appointments_text():
    lines = [HEADER] + [line_for(i) for i in range(1, 60001)]
    return "\n".join(lines) + "\n"


def write(name, text):
    data = text.encode("utf-8")
    path = os.path.join(OUT_DIR, name)
    with open(path, "wb") as fh:
        fh.write(data)
    return path


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    write("appointments.csv", appointments_text())
    write("appointments_empty.csv", HEADER + "\n")
    write("facilities.csv", FACILITIES)
    bad = 0
    for name, (size, sha) in EXPECTED.items():
        path = os.path.join(OUT_DIR, name)
        with open(path, "rb") as fh:
            data = fh.read()
        got_size, got_sha = len(data), hashlib.sha256(data).hexdigest()
        ok = got_size == size and got_sha == sha
        print("%s %s bytes=%d sha256=%s expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, got_size, got_sha, size, sha))
        bad += 0 if ok else 1
    if bad:
        print("FIXTURE MISMATCH: stop and report (report-before-change); nothing was changed")
        return 1
    print("FIXTURES OK (3 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
