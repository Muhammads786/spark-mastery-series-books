"""Chapters 11-13 fixture generator (chapter 11 Section 11.3; B05-v1-fixtures-and-derivations.md section 1).

Writes data/healix/ch11/visit-charges.csv, visit-charges-mutation.csv and
visit-charges-empty.csv by the generation rule (a pure function of the record
number i; no random numbers), then checks each file's size and SHA-256. A
mismatch stops the pack (exit 1, report-before-change); expected values are
never regenerated. Run from the workspace root:

    python tools/generate_visit_charges.py
"""
import hashlib
import os
import sys
from datetime import date, timedelta

OUT = os.path.join("data", "healix", "ch11")
HEADER = "visit_id,patient_id,facility_code,visit_date,duration_text,gross_fee,discount,payer,status"
PAYERS = ["MEDICARE", "PRIVATE", "MEDICARE", "DVA", "SELF"]
EXPECTED = {
    "visit-charges.csv": (12000, 812939, "47ca4456ad21746814195314f812ee2b80a7fb2bdb32c058c8986abee0f85032"),
    "visit-charges-mutation.csv": (12000, 812937, "94c206a733f598ad0221c065738e8c69754c835c6d927c9f16974e9d12428122"),
    "visit-charges-empty.csv": (0, 91, "dc58c7706c114d104c7ba87c30455f9e9865d0e97dbfc3ad514197d46cad51de"),
}


def record(i, mutation=False):
    code = "HX-CBD" if i % 10 <= 5 else ("HX-BLK" if i % 10 in (6, 7) else "HX-PAR")
    if i % 97 == 0:
        code = code.lower()
    if i % 89 == 0:
        code = " " + code + " "
    day = date(2026, 4, 6) + timedelta(days=(i - 1) % 7)
    visit_date = day.strftime("%Y-%m-%d")
    duration = str(10 + (13 * i % 50))
    if i % 199 == 0:
        duration += "m"
    if i % 211 == 0:
        duration = ""
    cents = 4500 + 125 * (37 * i % 120)
    gross = "%d.%02d" % (cents // 100, cents % 100)
    discount = "" if i % 11 == 0 else ("7.50" if i % 4 == 0 else "0.00")
    payer = PAYERS[(i // 10) % 5]
    status = "did_not_attend" if i % 13 == 0 else "attended"
    if i % 1000 == 250 or (mutation and i == 7):
        gross = "N/A"
    if i % 1000 == 750:
        visit_date = day.strftime("%d/%m/%Y")
    fields = ["V11-%05d" % i, "P11-%04d" % ((7 * i % 2503) + 1), code, visit_date, duration, gross,
              discount, payer, status]
    if i % 1000 == 500:
        fields = fields[:8]
    return ",".join(fields)


def main():
    os.makedirs(OUT, exist_ok=True)
    texts = {
        "visit-charges.csv": HEADER + "\n" + "".join(record(i) + "\n" for i in range(1, 12001)),
        "visit-charges-mutation.csv": HEADER + "\n" + "".join(record(i, True) + "\n" for i in range(1, 12001)),
        "visit-charges-empty.csv": HEADER + "\n",
    }
    bad = 0
    for name, text in texts.items():
        path = os.path.join(OUT, name)
        data = text.encode("utf-8")
        with open(path, "wb") as fh:
            fh.write(data)
        n, size, sha = EXPECTED[name]
        got = (text.count("\n") - 1, len(data), hashlib.sha256(data).hexdigest())
        ok = got == (n, size, sha)
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s expected_records=%d expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, got[0], got[1], got[2], n, size, sha))
    if bad:
        print("FIXTURE MISMATCH: stop and report (report-before-change); nothing was changed")
        return 1
    print("FIXTURES OK (3 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
