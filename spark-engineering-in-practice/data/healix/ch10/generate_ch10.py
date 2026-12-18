"""Chapter 10 input files (Section 10.3): the Chapter 8 lines split three ways by i mod 10.

Reads Chapter 8's generated extract data/healix/ch08/appointments.csv (run the
Chapter 8 generator first), checks its size and SHA-256, then writes

    data/healix/ch10/drop/hx-main-feed.csv     header + lines with i mod 10 in {0..5}
    data/healix/ch10/drop/hx-partner-feed.csv  header + lines with i mod 10 in {6, 7}
    data/healix/ch10/drop/hx-west-feed.csv     header + lines with i mod 10 in {8, 9}
    data/healix/ch10/late/hx-late-feed.csv     header only (= Chapter 8's appointments_empty.csv)
    data/healix/ch10/facilities.csv            byte copy of Chapter 8's facilities.csv

in increasing i, UTF-8, "\n" line endings, final "\n", no BOM, no quoting. Every
file's size and SHA-256 is checked against chapter 10 Section 10.3 and
b1-hx-ch10-ex01 v2 section 4. A mismatch stops the pack (exit 1,
report-before-change); expected values are never regenerated.

    python data/healix/ch10/generate_ch10.py
"""
import hashlib
import os
import shutil
import sys

CH08 = os.path.join("data", "healix", "ch08")
CH10 = os.path.join("data", "healix", "ch10")
CH08_EXPECTED = {
    "appointments.csv": (4465761, "c4d4bf2700d6588f8d8201cc6952326be24477b75b2289e3a3821268ec01d0a9"),
    "appointments_empty.csv": (84, "599adbf5ffabeec9ba63d55d649c800f294f520b31c29f96790ea3704ab6ca85"),
    "facilities.csv": (177, "d9d81c772b5562e0eb1836b59398242300d89695356d9ce70a31d6f1a4e04af5"),
}
FEEDS = [  # (path, set of i mod 10, records, bytes, sha256)
    (os.path.join("drop", "hx-main-feed.csv"), {0, 1, 2, 3, 4, 5}, 36000, 2679474,
     "14611a54b8f95b601f060b12c9556ac325d01d2a608e769eb75340b2d451754f"),
    (os.path.join("drop", "hx-partner-feed.csv"), {6, 7}, 12000, 893229,
     "ca1fbab95b695a9914e8fa710bf96101641dc93433caf2191192fc35846e8fdd"),
    (os.path.join("drop", "hx-west-feed.csv"), {8, 9}, 12000, 893226,
     "87448feb69fdde15682272ca2fa20fd3a9eedb08ba7bef3ff0bf77d357a560b3"),
]
LATE = (os.path.join("late", "hx-late-feed.csv"), 84,
        "599adbf5ffabeec9ba63d55d649c800f294f520b31c29f96790ea3704ab6ca85")
FACILITIES = ("facilities.csv", 177, "d9d81c772b5562e0eb1836b59398242300d89695356d9ce70a31d6f1a4e04af5")


def check(path, size, sha):
    with open(path, "rb") as fh:
        data = fh.read()
    got = (len(data), hashlib.sha256(data).hexdigest())
    ok = got == (size, sha)
    print("%s %s bytes=%d sha256=%s expected_bytes=%d expected_sha256=%s"
          % ("MATCH" if ok else "MISMATCH", path, got[0], got[1], size, sha))
    return ok


def main():
    bad = 0
    for name, (size, sha) in CH08_EXPECTED.items():
        bad += not check(os.path.join(CH08, name), size, sha)
    if bad:
        print("FIXTURE MISMATCH: Chapter 8 source files differ; stop and report (report-before-change)")
        return 1
    with open(os.path.join(CH08, "appointments.csv"), "rb") as fh:
        lines = fh.read().split(b"\n")
    if lines[-1] != b"":
        print("FIXTURE MISMATCH: Chapter 8 extract has no final newline")
        return 1
    header, records = lines[0], lines[1:-1]
    if len(records) != 60000:
        print("FIXTURE MISMATCH: Chapter 8 extract has %d records, expected 60000" % len(records))
        return 1
    for i, rec in enumerate(records, start=1):
        if not rec.startswith(b"A8-%05d," % i):
            print("FIXTURE MISMATCH: record %d does not start with A8-%05d" % (i, i))
            return 1
    for rel, mods, n_expected, size, sha in FEEDS:
        chosen = [rec for i, rec in enumerate(records, start=1) if i % 10 in mods]
        path = os.path.join(CH10, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(header + b"\n" + b"".join(rec + b"\n" for rec in chosen))
        print("%s records=%d (expected %d)" % (path, len(chosen), n_expected))
        bad += len(chosen) != n_expected
        bad += not check(path, size, sha)
    late_path = os.path.join(CH10, LATE[0])
    os.makedirs(os.path.dirname(late_path), exist_ok=True)
    with open(late_path, "wb") as fh:
        fh.write(header + b"\n")
    bad += not check(late_path, LATE[1], LATE[2])
    fac_path = os.path.join(CH10, FACILITIES[0])
    shutil.copyfile(os.path.join(CH08, "facilities.csv"), fac_path)
    bad += not check(fac_path, FACILITIES[1], FACILITIES[2])
    if bad:
        print("FIXTURE MISMATCH: stop and report (report-before-change); nothing was changed")
        return 1
    print("chapter 10 fixtures: 5 files, all MATCH")
    return 0


if __name__ == "__main__":
    sys.exit(main())
