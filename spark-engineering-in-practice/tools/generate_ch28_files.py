"""Chapter 28 generator: the seven data/healix/ch28 files by Section 28.3's rules (no random numbers).

100 appointments A28-0001 ... A28-0100 on 6 April 2026 (clinic by n mod 3); a booked event at 08:00 + (n - 1)
minutes UTC, a rescheduled event 60 minutes later for odd n, and a final event 120 minutes after the booking
(cancelled when n mod 5 = 0, did_not_attend when n mod 5 = 3, otherwise attended). The 250 events are sorted by
(event time, appointment, event kind) and numbered E28-0001 ...; file f holds events 50f - 49 ... 50f. The mutation
file is events-03.json with line 17's "facility_code" key written "facilty_code"; the empty file has no bytes.
Each file's lines, bytes and SHA-256 are checked against Section 28.3; a mismatch exits 1 (report-before-change).
    python tools/generate_ch28_files.py
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta

D = os.path.join("data", "healix", "ch28")
FAC = {0: "HX-BLK", 1: "HX-CBD", 2: "HX-PAR"}
# (lines, bytes, sha256) from Section 28.3 / b1-hx-ch28-ex01 v2 Section 4.
EXPECTED = {
    "events-01.json": (50, 10000, "5637dc220140a58b1328e6524a41ccc2fa211e28e6e3733a35dc6f24e1f51dbb"),
    "events-02.json": (50, 10070, "84ae9a0c8428a77c9f8dce3b1a6c982fe14e6da2f619eb7a7bbf87883f3bedad"),
    "events-03.json": (50, 10161, "ecb94d0f6d975690a4288204dc54efa13fa64c222ad92abd6fe3d88c47b033df"),
    "events-04.json": (50, 10189, "c7b6b3978d4d0cb4e4e2ce681a9fa2262903e021e62e589716aa3566e4df2faf"),
    "events-05.json": (50, 10170, "32251e6636a1b4fda29d660682b719d630b434cddb89bde7e1598c8a2a1d14fe"),
    "events-03-mutation.json": (50, 10160, "6c5c604e7d2d25f1f6989fe39efccf997263ffcfd44d42254d331ebb43449bbe"),
    "events-empty.json": (0, 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
}


def final_status(n):
    return {0: "cancelled", 3: "did_not_attend"}.get(n % 5, "attended")


def event_lines():
    t0 = datetime(2026, 4, 6, 8, 0, 0)
    ev = []
    for n in range(1, 101):
        b = t0 + timedelta(minutes=n - 1)
        ev.append((b, n, 0, "booked"))
        if n % 2 == 1:
            ev.append((b + timedelta(minutes=60), n, 1, "rescheduled"))
        ev.append((b + timedelta(minutes=120), n, 2, final_status(n)))
    ev.sort(key=lambda e: (e[0], e[1], e[2]))
    z = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
    out = []
    for i, (t, n, _k, st) in enumerate(ev, 1):
        rec = {"event_id": "E28-%04d" % i, "appointment_id": "A28-%04d" % n, "facility_code": FAC[n % 3],
               "status": st, "event_time_utc": z(t), "source_sequence": 280000 + i,
               "emitted_at_utc": z(t + timedelta(seconds=30))}
        out.append(json.dumps(rec, separators=(",", ":")))
    return out


def write(name, text):
    os.makedirs(D, exist_ok=True)
    with open(os.path.join(D, name), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)


def main():
    lines = event_lines()
    assert len(lines) == 250
    for f in range(5):
        write("events-%02d.json" % (f + 1), "\n".join(lines[50 * f:50 * f + 50]) + "\n")
    m = lines[100:150]
    m[16] = m[16].replace('"facility_code":', '"facilty_code":', 1)
    write("events-03-mutation.json", "\n".join(m) + "\n")
    write("events-empty.json", "")
    ok = True
    for name, want in EXPECTED.items():
        with open(os.path.join(D, name), "rb") as fh:
            data = fh.read()
        got = (data.count(b"\n"), len(data), hashlib.sha256(data).hexdigest())
        print("%s %s lines=%d bytes=%d sha256=%s" % ("OK      " if got == want else "MISMATCH", os.path.join(D, name), *got))
        if got != want:
            print("    expected lines=%d bytes=%d sha256=%s" % want)
            ok = False
    print("FIXTURE OK" if ok else "FIXTURE MISMATCH (report-before-change; nothing changed)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
