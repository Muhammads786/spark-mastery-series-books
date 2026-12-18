"""Independent re-derivation of the Chapter 3 expected tables (no Spark).

Method: parse the fixture with the csv module, convert each UTC instant to Australia/Sydney
with zoneinfo, group by (Sydney date, facility) and tally statuses; build the Part 5 / ex02
comparison by UTC date versus local date; repeat for the A3-011 mutation.
Prints the tables; exit 0 if they equal the chapter/spec tables transcribed below, else 1.
"""
import csv
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

SYD = ZoneInfo("Australia/Sydney")
PATH = sys.argv[1] if len(sys.argv) > 1 else "data/healix/ch03/appointments_extract.csv"

CHAPTER_TABLE = """2026-03-02 HX-BLK 2 1 0 1 0 0
2026-03-02 HX-CBD 2 1 1 0 0 0
2026-03-02 HX-PAR 2 1 0 0 1 0
2026-03-03 HX-BLK 2 1 1 0 0 0
2026-03-03 HX-CBD 2 1 0 1 0 0
2026-03-03 HX-PAR 2 1 0 0 0 1
2026-03-04 HX-BLK 2 1 0 0 1 0
2026-03-04 HX-CBD 2 1 1 0 0 0
2026-03-04 HX-PAR 2 0 0 1 0 1
2026-03-05 HX-BLK 2 1 0 0 0 1
2026-03-05 HX-CBD 2 0 0 0 1 1
2026-03-05 HX-PAR 2 1 1 0 0 0"""
COMPARE_ORIG = """2026-03-01 HX-BLK 1 0 -1
2026-03-02 HX-BLK 1 2 1
2026-03-02 HX-CBD 2 2 0
2026-03-02 HX-PAR 3 2 -1
2026-03-03 HX-BLK 2 2 0
2026-03-03 HX-CBD 3 2 -1
2026-03-03 HX-PAR 1 2 1
2026-03-04 HX-BLK 2 2 0
2026-03-04 HX-CBD 1 2 1
2026-03-04 HX-PAR 2 2 0
2026-03-05 HX-BLK 2 2 0
2026-03-05 HX-CBD 2 2 0
2026-03-05 HX-PAR 2 2 0"""
COMPARE_MUT = COMPARE_ORIG.replace("2026-03-02 HX-PAR 3 2 -1", "2026-03-02 HX-PAR 2 2 0").replace(
    "2026-03-03 HX-PAR 1 2 1", "2026-03-03 HX-PAR 2 2 0")


def load(path, mutate=False):
    rows = list(csv.DictReader(open(path, encoding="utf-8", newline="")))
    if mutate:
        for r in rows:
            if r["appointment_id"] == "A3-011":
                assert r["scheduled_start_utc"] == "2026-03-02T22:30:00Z"
                r["scheduled_start_utc"] = "2026-03-03T01:00:00Z"
    for r in rows:
        utc = datetime.strptime(r["scheduled_start_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        r["utc_date"] = utc.date().isoformat()
        r["local_date"] = utc.astimezone(SYD).date().isoformat()
    return rows


def daily(rows):
    agg = defaultdict(Counter)
    for r in rows:
        agg[(r["local_date"], r["facility_code"])][r["status"]] += 1
    out = []
    for k in sorted(agg):
        c = agg[k]
        out.append(f"{k[0]} {k[1]} {sum(c.values())} {c['attended']} {c['cancelled']} "
                   f"{c['did_not_attend']} {c['rescheduled']} {c['booked']}")
    return "\n".join(out)


def compare(rows):
    u = Counter((r["utc_date"], r["facility_code"]) for r in rows)
    loc = Counter((r["local_date"], r["facility_code"]) for r in rows)
    return "\n".join(f"{k[0]} {k[1]} {u[k]} {loc[k]} {loc[k] - u[k]}" for k in sorted(set(u) | set(loc)))


ok = True
rows = load(PATH)
d = daily(rows)
print("daily (derived):\n" + d)
ok &= d == CHAPTER_TABLE
print("daily agrees with chapter table:", d == CHAPTER_TABLE)
crossing = sorted(r["appointment_id"] for r in rows if r["utc_date"] != r["local_date"])
print("cross-midnight:", crossing)
ok &= crossing == ["A3-001", "A3-011", "A3-015"]
c = compare(rows)
print("compare original (derived):\n" + c)
print("compare original agrees:", c == COMPARE_ORIG, " sum|diff| =", sum(abs(int(x.split()[4])) for x in c.splitlines()))
ok &= c == COMPARE_ORIG
m = compare(load(PATH, mutate=True))
print("compare mutated agrees:", m == COMPARE_MUT, " sum|diff| =", sum(abs(int(x.split()[4])) for x in m.splitlines()))
ok &= m == COMPARE_MUT
print("DERIVATION OK (ch03)" if ok else "DERIVATION MISMATCH (ch03)")
sys.exit(0 if ok else 1)
