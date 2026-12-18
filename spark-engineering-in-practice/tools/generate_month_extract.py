"""Chapter 23 generator: data/healix/ch23/appointments-2026-03.csv by Section 23.3's rule.

Writes the file, then checks records, bytes and SHA-256 against Section 23.3; a mismatch exits 1
(report-before-change: nothing is "fixed" by changing the expected value).
    python tools/generate_month_extract.py
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta

OUT = os.path.join("data", "healix", "ch23", "appointments-2026-03.csv")
EXPECTED = (1280, 107683, "ea326ee826534b5fc5d5d9d21f7ed42241c0c316bdc45ef78e024c5e3a981e59")
HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
WEEKDAY_SLOTS, SATURDAY_SLOTS = (24, 20, 16), (12, 0, 8)


def status(n):
    if n % 11 == 0:
        return "cancelled"
    if n % 7 == 0:
        return "did_not_attend"
    if n % 13 == 0:
        return "rescheduled"
    return "attended"


def lines():
    out, n = [HEADER], 0
    for t in range(27):
        if t % 7 == 6:
            continue  # Sunday: no clinic opens
        day = datetime(2026, 3, 2) + timedelta(days=t)
        slots = SATURDAY_SLOTS if t % 7 == 5 else WEEKDAY_SLOTS
        for c, code in enumerate(CLINICS):
            for s in range(slots[c]):
                n += 1
                start = day + timedelta(hours=8, minutes=20 * s) - timedelta(hours=11)  # Sydney UTC+11 all March
                out.append(",".join(("A23-%04d" % n, "P23-%04d" % ((7 * n) % 400 + 1), code,
                                     start.strftime("%Y-%m-%dT%H:%M:00Z"), status(n), str(230000 + n),
                                     "2026-03-29T14:00:00Z")))
    return out


def main():
    body = ("\n".join(lines()) + "\n").encode("utf-8")
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "wb") as fh:
        fh.write(body)
    got = (body.count(b"\n") - 1, len(body), hashlib.sha256(body).hexdigest())
    print("%s records=%d bytes=%d sha256=%s" % ((OUT,) + got))
    if got != EXPECTED:
        print("FIXTURE MISMATCH %s: got %s expected %s" % (OUT, got, EXPECTED))
        return 1
    print("FIXTURE OK %s (Section 23.3)" % OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
