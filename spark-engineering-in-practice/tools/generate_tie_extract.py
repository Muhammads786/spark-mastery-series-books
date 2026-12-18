"""Chapter 24 generator: data/healix/ch24/appointments-2026-03-tie.csv by Section 24.3's rule.

Chapter 23's extract (checked first by its own SHA-256) with one field of one line changed: in the line of
A23-1201, scheduled_start_utc 2026-03-26T21:00:00Z becomes 2026-03-18T02:20:00Z (the start of A23-0801).
Records, bytes and SHA-256 are checked against Section 24.3; a mismatch exits 1 (report-before-change).
    python tools/generate_tie_extract.py
"""
import hashlib
import os
import sys

SRC = os.path.join("data", "healix", "ch23", "appointments-2026-03.csv")
SRC_SHA = "ea326ee826534b5fc5d5d9d21f7ed42241c0c316bdc45ef78e024c5e3a981e59"
OUT = os.path.join("data", "healix", "ch24", "appointments-2026-03-tie.csv")
EXPECTED = (1280, 107683, "39e577416e197c3e01195f75a7ac698a9e85692b6555de03e904a1951b40c7b7")


def main():
    with open(SRC, "rb") as fh:
        body = fh.read()
    if hashlib.sha256(body).hexdigest() != SRC_SHA:
        print("FIXTURE MISMATCH %s: not the Chapter 23 extract" % SRC)
        return 1
    lines = body.decode("utf-8").split("\n")
    hits = [i for i, ln in enumerate(lines) if ln.startswith("A23-1201,")]
    if len(hits) != 1:
        print("FIXTURE MISMATCH: A23-1201 found %d times" % len(hits))
        return 1
    f = lines[hits[0]].split(",")
    if f[1] != "P23-0008" or f[3] != "2026-03-26T21:00:00Z":
        print("FIXTURE MISMATCH: A23-1201 line is %s" % lines[hits[0]])
        return 1
    f[3] = "2026-03-18T02:20:00Z"
    lines[hits[0]] = ",".join(f)
    out = "\n".join(lines).encode("utf-8")
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "wb") as fh:
        fh.write(out)
    got = (out.count(b"\n") - 1, len(out), hashlib.sha256(out).hexdigest())
    print("%s records=%d bytes=%d sha256=%s" % ((OUT,) + got))
    print("changed: %s" % lines[hits[0]])
    if got != EXPECTED:
        print("FIXTURE MISMATCH %s: got %s expected %s" % (OUT, got, EXPECTED))
        return 1
    print("FIXTURE OK %s (Section 24.3)" % OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
