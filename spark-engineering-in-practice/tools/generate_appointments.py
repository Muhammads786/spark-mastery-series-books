"""Write Chapter 19's three appointment extracts by the rule of Section 19.3 and check them.

Writes data/healix/ch19/appointments.csv, appointments-mutation.csv and appointments-empty.csv
(UTF-8, "\\n" line endings, a final "\\n", no BOM, no quoted fields), then checks each file's
records, bytes and SHA-256 against the chapter. Exit 0 when all three match; exit 1 on any
difference (stop and report; the expected values are never regenerated).
"""
import hashlib
import os
import sys
from datetime import date, timedelta

OUT = os.path.join("data", "healix", "ch19")
HEADER = ("appointment_id,patient_id,facility_code,scheduled_start_utc,status,extracted_at_utc,care_request_id,"
          "rescheduled_from_appointment_id")
STATUSES = ["attended", "booked", "attended", "cancelled", "attended", "did_not_attend", "rescheduled"]
EXPECTED = {  # file -> (records, bytes, sha256), chapter Section 19.3
    "appointments.csv": (1000, 88155, "6542de0d12dc84fd249bced4b5e10a6cc2d367e3715f4ad424086ab0a6ac3a30"),
    "appointments-mutation.csv": (1000, 87759, "c7d787637c6d439fc9cb711a8c72d6b6a4c6a31551fcb0dbbf65a1c2d193c54b"),
    "appointments-empty.csv": (0, 132, "682bb8bc3d1371b031ac53ff39b5ea7856e205b8b99d79347f5668cea9ee1392"),
}


def record(i, mutation=False):
    """Record i (1..993) after the export's defects, as one line without its line ending."""
    day = date(2026, 3, 2) + timedelta(days=(i - 1) % 4)
    hour, minute = i % 9, 15 * (i % 4)
    iso = "%sT%02d:%02d:00Z" % (day.isoformat(), hour, minute)
    aus = "%02d/%02d/%d %02d:%02d" % (day.day, day.month, day.year, hour, minute)
    ts = aus if (i % 125 == 61 or (mutation and 301 <= i <= 400)) else iso
    facility = ["HX-PAR", "HX-BLK", "HX-CBD"][i % 3]
    if i % 250 == 125:
        facility = "HX-TEST"
    if i % 97 == 50 or i == 811:
        facility = ""
    status = STATUSES[i % 7]
    if i % 160 == 99:
        status = "no_show"
    fields = ["A19-%04d" % i, "P19-%04d" % ((7 * i) % 400 + 1), facility, ts, status, "2026-03-05T14:00:00Z",
              "CR19-%04d" % i, ""]
    if i % 200 == 37:
        fields = fields[:7]  # the last field and its comma are missing
    return ",".join(fields)


def build(mutation=False):
    lines = [HEADER] + [record(i, mutation) for i in range(1, 994)]
    lines += [record(i, mutation) for i in (140, 280, 420, 560, 700, 840, 980)]  # the export retried seven records
    return ("\n".join(lines) + "\n").encode("utf-8")


def main():
    os.makedirs(OUT, exist_ok=True)
    blobs = {"appointments.csv": build(), "appointments-mutation.csv": build(True),
             "appointments-empty.csv": (HEADER + "\n").encode("utf-8")}
    bad = 0
    for name, blob in blobs.items():
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(blob)
        records, size, sha = blob.count(b"\n") - 1, len(blob), hashlib.sha256(blob).hexdigest()
        want = EXPECTED[name]
        ok = (records, size, sha) == want
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s" % ("MATCH" if ok else "MISMATCH", path, records, size, sha))
        if not ok:
            print("  expected records=%d bytes=%d sha256=%s" % want)
    print("FIXTURES OK (3 files)" if not bad else "FIXTURES DIFFER: %d of 3 (stop and report)" % bad)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
