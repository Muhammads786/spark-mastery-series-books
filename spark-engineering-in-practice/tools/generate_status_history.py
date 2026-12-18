"""Chapter 15 status-history generator (chapter Draft v2 Section 15.3; B06-CH15-v1 fixtures section 1, AMB-HX-80).

Writes data/healix/ch15/appointment-status-history.csv, -mutation.csv and -empty.csv by
the generation rule (a pure function of the appointment number a; no random numbers),
then checks each file's data rows, size and SHA-256. A mismatch stops the pack (exit 1,
report-before-change); the expected values are never regenerated. Run from the
workspace root:

    python tools/generate_status_history.py
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta, timezone

OUT = os.path.join("data", "healix", "ch15")
HEADER = "appointment_id,status,status_changed_at_utc,source_sequence,source_system"
FINAL = ["attended", "cancelled", "did_not_attend", "attended", "attended"]
START = datetime(2026, 4, 6, tzinfo=timezone.utc)
EXPECTED = {  # data rows, bytes, SHA-256
    "appointment-status-history.csv": (4018, 219718, "23db4b7b2e5afcb05bdef48a31c81430af58c7070e40322199328b8e6d5250a9"),
    "appointment-status-history-mutation.csv": (4018, 219712,
                                                "53a0adc3e9b7f4d13a35778e0c7638e6adc1f03279ac2fc4ff06bf62a3894fcf"),
    "appointment-status-history-empty.csv": (0, 74, "7b75d3a3d048c484dad0773972819ac83d7a4b2639d779afff661e4d7939b522"),
}


def changes(a, mutation=False):
    """The (status, time text) changes of appointment a, oldest first."""
    c = 1 + a % 3
    final = FINAL[a % 5]
    if mutation and a == 2:
        final = "attended"  # the planted change (normally did_not_attend)
    statuses = {1: ["booked"], 2: ["booked", final], 3: ["booked", "rescheduled", final]}[c]
    base = START + timedelta(minutes=(a - 1) % 1440)
    step = timedelta(hours=1 + a % 7)
    times = [base + j * step for j in range(c)]
    if a % 97 == 0 and c >= 2:
        times[-1] = times[-2]  # same-instant tie
    return [(s, t.strftime("%Y-%m-%dT%H:%M:%SZ")) for s, t in zip(statuses, times)]


def rows(mutation=False):
    out, last, seq = [], {}, 0
    hist = {a: changes(a, mutation) for a in range(1, 2001)}
    for j in range(3):
        for a in range(1, 2001):
            if j < len(hist[a]):
                seq += 1
                status, t = hist[a][j]
                row = ["A15-%04d" % a, status, t, str(seq), "scheduling"]
                out.append(row)
                last[a] = row
    k = 4001
    for a in range(1, 2001):
        if a % 251 == 0:
            out.append(list(last[a]))
        if a % 401 == 0:
            r = list(last[a])
            r[1] = "attended" if r[1] == "cancelled" else "cancelled"
            out.append(r)
        if a % 331 == 0:
            k += 1
            out.append(["A15-%04d" % a, "attended", "", str(k), "scheduling"])
    return out


def main():
    os.makedirs(OUT, exist_ok=True)
    bodies = {
        "appointment-status-history.csv": rows(),
        "appointment-status-history-mutation.csv": rows(mutation=True),
        "appointment-status-history-empty.csv": [],
    }
    bad = 0
    for name, body in bodies.items():
        data = (HEADER + "\n" + "".join(",".join(r) + "\n" for r in body)).encode("utf-8")
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(data)
        got = (len(body), len(data), hashlib.sha256(data).hexdigest())
        ok = got == EXPECTED[name]
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s expected_records=%d expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, *got, *EXPECTED[name]))
    if bad:
        print("FIXTURE MISMATCH: %d file(s) differ; stop and report (nothing changed)" % bad)
        return 1
    print("FIXTURES OK (3 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
