"""Chapter 9 input files (Section 9.3): byte copies of Chapter 8's generated files.

Copies data/healix/ch08/{appointments.csv, appointments_empty.csv, facilities.csv}
into data/healix/ch09/ and checks each copy's size and SHA-256 against the values
fixed in chapter 9 Section 9.3 and b1-hx-ch09-ex01 v2 section 4. A copy whose
checksum differs stops the pack (exit 1, report-before-change); expected values
are never regenerated. Run from the workspace root after the Chapter 8 generator:

    python data/healix/ch09/copy_from_ch08.py
"""
import hashlib
import os
import shutil
import sys

SRC = os.path.join("data", "healix", "ch08")
DST = os.path.join("data", "healix", "ch09")
EXPECTED = {
    "appointments.csv": (4465761, "c4d4bf2700d6588f8d8201cc6952326be24477b75b2289e3a3821268ec01d0a9"),
    "appointments_empty.csv": (84, "599adbf5ffabeec9ba63d55d649c800f294f520b31c29f96790ea3704ab6ca85"),
    "facilities.csv": (177, "d9d81c772b5562e0eb1836b59398242300d89695356d9ce70a31d6f1a4e04af5"),
}


def main():
    os.makedirs(DST, exist_ok=True)
    bad = 0
    for name, (size, sha) in EXPECTED.items():
        dst = os.path.join(DST, name)
        shutil.copyfile(os.path.join(SRC, name), dst)
        with open(dst, "rb") as fh:
            data = fh.read()
        got = (len(data), hashlib.sha256(data).hexdigest())
        ok = got == (size, sha)
        bad += not ok
        print("%s %s bytes=%d sha256=%s expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", dst, got[0], got[1], size, sha))
    if bad:
        print("FIXTURE MISMATCH: stop and report (report-before-change); nothing was changed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
