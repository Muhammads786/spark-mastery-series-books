"""Chapter 16 fixture generator (chapter Draft v2 Section 16.3; B06-CH16-v1 fixtures section 1).

Writes data/healix/ch16/facilities.csv, sessions.csv, sessions-mutation.csv and
sessions-empty.csv by the generation rule (a pure function of the session number i;
no random numbers; zoneinfo for every local time), asserts that every generated local
time exists and round-trips through its zone, then checks each file's data rows, size
and SHA-256. A mismatch stops the pack (exit 1, report-before-change); the expected
values are never regenerated. facilities.csv is reused unchanged by Chapter 34. Run
from the workspace root:

    python tools/generate_sessions.py
"""
import copy
import hashlib
import os
import sys
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

OUT = os.path.join("data", "healix", "ch16")
UTC = timezone.utc
SYD, BNE = ZoneInfo("Australia/Sydney"), ZoneInfo("Australia/Brisbane")
ZONE = {"HX-BLK": SYD, "HX-CBD": SYD, "HX-PAR": SYD, "HX-BNE": BNE}
CODES = ["HX-BLK", "HX-BNE", "HX-CBD", "HX-PAR"]  # by i mod 4
N = 2800
HEADER = "session_id,facility_code,channel,started_at,ended_at"
FACILITIES = ("facility_code,facility_name,timezone\n"
              "HX-BLK,Healix Blacktown Clinic,Australia/Sydney\n"
              "HX-CBD,Healix City Clinic,Australia/Sydney\n"
              "HX-PAR,Healix Parramatta Clinic,Australia/Sydney\n"
              "HX-BNE,Healix Brisbane Clinic,Australia/Brisbane\n")
APPENDED = [  # rows 2801-2810, in this order (Section 16.3)
    ["S16-9001", "", "telehealth", "2026-04-04T14:30:00Z", "2026-04-04T16:30:00Z"],
    ["S16-9002", "", "telehealth", "2026-04-05T02:30:00", "2026-04-05T02:50:00"],
    ["S16-9003", "HX-CBD", "clinic", "2026-04-03 09:15", "2026-04-03 09:40"],
    ["S16-9004", "HX-BNE", "clinic", "03/04/2026 10:00", ""],
    ["S16-9005", "HX-PAR", "clinic", "2026-04-06T10:00:00+10:00", "2026-04-06T09:40:00+10:00"],
    ["S16-9006", "", "telehealth", "2026-04-02T03:00:00Z", "2026-04-02T02:55:00Z"],
    ["S16-9007", "HX-NEW", "clinic", "2026-04-03T11:00:00+10:00", "2026-04-03T11:30:00+10:00"],
    ["S16-9008", "HX-GCT", "clinic", "2026-04-07T15:20:00+10:00", "2026-04-07T15:45:00+10:00"],
    ["S16-9009", "", "telehealth", "", "2026-04-03T05:00:00Z"],
    ["S16-9010", "HX-CBD", "clinic", "", ""],
]
EXPECTED = {  # data rows, bytes, SHA-256
    "facilities.csv": (4, 226, "1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645"),
    "sessions.csv": (2810, 202276, "8cf188841937f913ed21ae27cb203c2c69e306c169e7ac0d3e4093891694a3f8"),
    "sessions-mutation.csv": (2810, 202276, "2fadedd2461770ae4a1d17fc9b69b7ad33035d72faeba551dba17d4b6399d061"),
    "sessions-empty.csv": (0, 53, "154c574c0bab36d6ae094848a021464b5eb67d0d65619e77b09837d1852d3a12"),
}
MUTATED = "S16-0578"


def with_offset(t, zone):
    """Local time in the zone with the offset in force at that instant: 2026-04-02T08:14:00+11:00."""
    s = t.astimezone(zone).strftime("%Y-%m-%dT%H:%M:%S%z")
    return s[:-2] + ":" + s[-2:]


def in_utc(t):
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def generated_rows():
    out = []
    for i in range(1, N + 1):
        tele = i % 5 == 0
        fac = "" if tele else CODES[i % 4]
        zone = SYD if tele else ZONE[fac]
        d = date(2026, 4, 1) + timedelta(days=(i - 1) % 7)
        m = (i * 53) % 1440 if tele else 420 + (i * 37) % 1020
        # A local time in Sydney's repeated hour is the first occurrence for odd i, the second for even i.
        local = datetime(d.year, d.month, d.day, m // 60, m % 60, tzinfo=zone, fold=0 if i % 2 else 1)
        start = local.astimezone(UTC)
        if start.astimezone(zone).replace(tzinfo=None) != local.replace(tzinfo=None):
            raise SystemExit("local time does not exist or does not round-trip: S16-%04d" % i)
        dur = 10 + (i * 7) % 50
        end = None if i % 41 == 0 else start + timedelta(minutes=dur)
        fmt = in_utc if tele else (lambda t, z=zone: with_offset(t, z))
        out.append(["S16-%04d" % i, fac, "telehealth" if tele else "clinic", fmt(start),
                    "" if end is None else fmt(end)])
    return out


def mutate(rows):
    """S16-0578 written with +10:00 instead of +11:00 in both fields (winter time a day early)."""
    for r in rows:
        if r[2] == "clinic" and r[1] != "HX-BNE" and r[3].startswith("2026-04-04T23") and r[3].endswith("+11:00"):
            r[3] = r[3][:-6] + "+10:00"
            r[4] = (r[4][:-6] + "+10:00") if r[4] else ""
            return r[0]
    raise SystemExit("no mutation candidate")


def text(rows):
    return HEADER + "\n" + "".join(",".join(r) + "\n" for r in rows)


def main():
    os.makedirs(OUT, exist_ok=True)
    rows = generated_rows() + copy.deepcopy(APPENDED)
    mut = copy.deepcopy(rows)
    moved = mutate(mut)
    files = {"facilities.csv": FACILITIES, "sessions.csv": text(rows), "sessions-mutation.csv": text(mut),
             "sessions-empty.csv": HEADER + "\n"}
    bad = 0 if moved == MUTATED else 1
    print("mutated row: %s (expected %s)" % (moved, MUTATED))
    for name, body in files.items():
        data = body.encode("utf-8")
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(data)
        got = (body.count("\n") - 1, len(data), hashlib.sha256(data).hexdigest())
        ok = got == EXPECTED[name]
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s expected_records=%d expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, *got, *EXPECTED[name]))
    if bad:
        print("FIXTURE MISMATCH: stop and report (nothing changed)")
        return 1
    print("FIXTURES OK (4 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
