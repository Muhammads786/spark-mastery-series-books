"""Chapter 14 lookup files (chapter Draft v2 Section 14.3; B06-CH14-v1 fixtures section 1 and the
D-106 addendum section 2 for payers.csv).

Writes data/healix/ch14/clinics.csv, clinics-duplicate.csv and payers.csv byte for byte
(UTF-8, ',' separator, LF line endings, a final LF, no BOM, no quoting), then checks each
file's size and SHA-256. A mismatch stops the pack (exit 1, report-before-change); the
expected values are never regenerated. Run from the workspace root:

    python tools/write_ch14_lookups.py
"""
import hashlib
import os
import sys

OUT = os.path.join("data", "healix", "ch14")
CLINICS = [
    "facility_code,facility_name,timezone",
    "HX-BLK,Healix Blacktown Clinic,Australia/Sydney",
    "HX-CBD,Healix City Clinic,Australia/Sydney",
    "HX-PAR,Healix Parramatta Clinic,Australia/Sydney",
]
FILES = {
    "clinics.csv": CLINICS,
    "clinics-duplicate.csv": CLINICS + ["HX-BLK,Healix Blacktown,Australia/Sydney"],
    "payers.csv": [
        "payer,payer_name,funding",
        "DVA,Department of Veterans' Affairs,government",
        "MEDICARE,Medicare,government",
        "PRIVATE,Private health insurer,insurer",
        "SELF,Self-funded,patient",
    ],
}
EXPECTED = {  # rows (after the header), bytes, SHA-256
    "clinics.csv": (3, 177, "d9d81c772b5562e0eb1836b59398242300d89695356d9ce70a31d6f1a4e04af5"),
    "clinics-duplicate.csv": (4, 218, "79535b6afeb04dc2a888454a43ea2d7e5be7860b3b5cd595b2e4243551fe2a8a"),
    "payers.csv": (4, 165, "e05a19084d3491a402ba6d92b0aaf8bb38c0fee2fe33d5e8d15b6d6116562018"),
}


def main():
    os.makedirs(OUT, exist_ok=True)
    bad = 0
    for name, lines in FILES.items():
        data = ("\n".join(lines) + "\n").encode("utf-8")
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(data)
        rows, size, sha = len(lines) - 1, len(data), hashlib.sha256(data).hexdigest()
        want = EXPECTED[name]
        ok = (rows, size, sha) == want
        bad += not ok
        print("%s %s rows=%d bytes=%d sha256=%s expected_rows=%d expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, rows, size, sha, *want))
    if bad:
        print("LOOKUP MISMATCH: %d file(s) differ; stop and report (nothing changed)" % bad)
        return 1
    print("LOOKUPS OK (3 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
