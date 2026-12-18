"""Chapter 25 generator: the three data/healix/ch25 files by Section 25.3's rules (no random numbers).

appointments-2026-04.csv (2 000 records; P25-0000 holds n mod 5 in {1, 2, 3}), patients.csv (401 rows: the
placeholder, then P25-0001..P25-0400) and appointments-2026-04-orphan.csv (the extract with A25-0005's
patient_id changed to P25-0401). Records, bytes and SHA-256 are checked against Section 25.3; a mismatch exits 1
(report-before-change).
    python tools/generate_ch25_files.py
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta, timezone

D = os.path.join("data", "healix", "ch25")
EXTRACT = os.path.join(D, "appointments-2026-04.csv")
REGISTER = os.path.join(D, "patients.csv")
ORPHAN = os.path.join(D, "appointments-2026-04-orphan.csv")
EXPECTED = {
    EXTRACT: (2000, 168201, "7a0f3c5d47706f56affe3d6413b0ebc1236a7fe3e157a3e6efcd69a3d96becce"),
    REGISTER: (401, 7966, "51c2047ecfe0f3042c4c76996988dd00486ad0b3eaa2bc183880a869b1ab65de"),
    ORPHAN: (2000, 168201, "684a2b5847b0ca4ef77a416796b766b22c61710608ee3eb14b127e19e47c79f2"),
}
HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
START = datetime(2026, 4, 1, tzinfo=timezone.utc)


def status(n):
    if n % 11 == 0:
        return "cancelled"
    if n % 7 == 0:
        return "did_not_attend"
    if n % 13 == 0:
        return "rescheduled"
    return "attended"


def extract_lines(orphan=False):
    out, k = [HEADER], 0
    for n in range(1, 2001):
        if n % 5 in (1, 2, 3):
            pid = "P25-0000"
        else:
            k += 1
            pid = "P25-%04d" % ((7 * k) % 400 + 1)
        if orphan and n == 5:
            pid = "P25-0401"
        start = (START + timedelta(minutes=15 * (n - 1))).strftime("%Y-%m-%dT%H:%M:%SZ")
        out.append("A25-%04d,%s,%s,%s,%s,%d,2026-04-22T00:00:00Z" % (n, pid, CLINICS[n % 3], start, status(n),
                                                                     250000 + n))
    return out


def register_lines():
    out = ["patient_id,sms_consent,home_facility_code", "P25-0000,unknown,HX-CBD"]
    for k in range(1, 401):
        out.append("P25-%04d,%s,%s" % (k, "no" if k % 4 == 0 else "yes", CLINICS[k % 3]))
    return out


def main():
    os.makedirs(D, exist_ok=True)
    bad = 0
    normal = extract_lines()
    orphan = extract_lines(orphan=True)
    for path, lines in ((EXTRACT, normal), (REGISTER, register_lines()), (ORPHAN, orphan)):
        body = ("\n".join(lines) + "\n").encode("utf-8")
        with open(path, "wb") as fh:
            fh.write(body)
        got = (len(lines) - 1, len(body), hashlib.sha256(body).hexdigest())
        print("%s records=%d bytes=%d sha256=%s" % ((path,) + got))
        if got != EXPECTED[path]:
            print("FIXTURE MISMATCH %s: got %s expected %s" % (path, got, EXPECTED[path]))
            bad += 1
    diff = [(a, b) for a, b in zip(normal, orphan) if a != b]
    print("orphan file differs from the extract in %d line(s): %s" % (len(diff), diff[0][1] if diff else "-"))
    if len(diff) != 1:
        bad += 1
    if bad:
        return 1
    print("FIXTURE OK %s, %s, %s (Section 25.3)" % (EXTRACT, REGISTER, ORPHAN))
    return 0


if __name__ == "__main__":
    sys.exit(main())
