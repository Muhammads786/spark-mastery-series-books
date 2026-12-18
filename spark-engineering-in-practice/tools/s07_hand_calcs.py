"""S07 plain-Python hand calculations (no Spark): the chapter's expected values from the files' bytes.

    python tools/s07_hand_calcs.py ch26|ch27
Each line prints CALC <name> got=<x> expected=<y> MATCH|DIFFERS; exit 0 only when every line matches.
The expected values are copied from the chapter masters and specifications (Draft v2) and from
docs/review/B10-CH26-v1-fixtures-and-derivations.md; nothing is recomputed into them (report-before-change).
"""
import csv
import math
import os
import sys
from collections import Counter

RESULTS = []
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")


def calc(name, got, expected):
    ok = got == expected
    RESULTS.append(ok)
    print("CALC %-44s got=%s expected=%s %s" % (name, got, expected, "MATCH" if ok else "DIFFERS"))


def read(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ---- Chapter 26 ------------------------------------------------------------------------------
CH26_DAILY = [os.path.join("data", "healix", "ch26", "daily", "appointments-2026-04-%02d.csv" % d) for d in range(1, 31)]
CH26_MUTATION = os.path.join("data", "healix", "ch26", "appointments-2026-04-17-mutation.csv")


def ch26():
    days = [read(p) for p in CH26_DAILY]
    month = [r for d in days for r in d]
    calc("ch26 month rows", len(month), 1356)
    calc("ch26 distinct appointment ids", len({r["appointment_id"] for r in month}), 1356)
    per = Counter(r["facility_code"] for r in month)
    calc("ch26 rows per clinic", sorted(per.items()), [("HX-BLK", 452), ("HX-CBD", 452), ("HX-PAR", 452)])
    seq = {c: sum(int(r["source_sequence"]) for r in month if r["facility_code"] == c) for c in CLINICS}
    calc("ch26 seq_sum", sum(seq.values()), 353480046)
    calc("ch26 seq_sum per clinic", [seq[c] for c in CLINICS], [117827134, 117826230, 117826682])
    cells = Counter((r["scheduled_start_utc"][:10], r["facility_code"]) for r in month)
    calc("ch26 (date, clinic) cells", len(cells), 90)
    calc("ch26 cell sizes min..max", (min(cells.values()), max(cells.values())), (12, 18))
    calc("ch26 day sizes min..max", (min(len(d) for d in days), max(len(d) for d in days)), (36, 54))
    # Files per layout from Section 26.5's rule.
    calc("ch26 events files (one per clinic per daily write)", sum(len({r["facility_code"] for r in d}) for d in days), 90)
    calc("ch26 compact files (one per directory)", len(per), 3)
    calc("ch26 fine files (one per cell)", len(cells), 90)
    calc("ch26 capped files (ceil(rows / 150) per clinic)", sum(math.ceil(n / 150) for n in per.values()), 12)
    calc("ch26 capped smallest file records", sorted(n - 150 * (math.ceil(n / 150) - 1) for n in per.values()), [2, 2, 2])
    calc("ch26 cap 200 files / smallest (Section 26.9 q4)", (sum(math.ceil(n / 200) for n in per.values()),
                                                             min(n - 200 * (math.ceil(n / 200) - 1) for n in per.values())),
         (9, 52))
    st = Counter((r["facility_code"], r["status"]) for r in month)
    calc("ch26 clinic x status report", [st[(c, s)] for c in CLINICS for s in ("attended", "cancelled", "did_not_attend",
                                                                             "rescheduled")],
         [325, 41, 59, 27, 325, 41, 59, 27, 325, 41, 58, 28])
    calc("ch26 date report rows / total", (len({r["scheduled_start_utc"][:10] for r in month}), len(month)), (30, 1356))
    mut = read(CH26_MUTATION)
    day17 = days[16]
    changed = [(a["appointment_id"], a["facility_code"], b["facility_code"]) for a, b in zip(day17, mut) if a != b]
    calc("ch26 mutation changed line", changed, [("A26-0731", "HX-PAR", "")])
    calc("ch26 3d files (cap 1)", len(month), 1356)
    calc("ch26 3e HX-PAR after the null clinic", per["HX-PAR"] - 1, 451)
    calc("ch26 3g appended twice rows / seq_sum", (2 * len(month), 2 * sum(seq.values())), (2712, 706960092))
    calc("ch26 ex02 survivor HX-PAR rows / seq_sum", (per["HX-PAR"], seq["HX-PAR"]), (452, 117826682))
    calc("ch26 ex02 rows lost", len(month) - per["HX-PAR"], 904)


# ---- Chapter 27 ------------------------------------------------------------------------------
CH27_EXTRACT = os.path.join("data", "healix", "ch25", "appointments-2026-04.csv")
CH27_REGISTER = os.path.join("data", "healix", "ch25", "patients.csv")
EXPECTED_REPORT = [("HX-BLK", "no", 66), ("HX-BLK", "unknown", 400), ("HX-BLK", "yes", 200),
                   ("HX-CBD", "no", 67), ("HX-CBD", "unknown", 400), ("HX-CBD", "yes", 200),
                   ("HX-PAR", "no", 67), ("HX-PAR", "unknown", 400), ("HX-PAR", "yes", 200)]


def ch27():
    appts, reg = read(CH27_EXTRACT), read(CH27_REGISTER)
    consent = {r["patient_id"]: r["sms_consent"] for r in reg}
    calc("ch27 extract rows / register rows", (len(appts), len(reg)), (2000, 401))
    calc("ch27 orphans (normal)", [a["appointment_id"] for a in appts if a["patient_id"] not in consent], [])
    rep = Counter((a["facility_code"], consent[a["patient_id"]]) for a in appts)
    calc("ch27 report", sorted((k[0], k[1], v) for k, v in rep.items()), EXPECTED_REPORT)
    calc("ch27 report total (J1)", sum(rep.values()), 2000)
    calc("ch27 join exchanges (both sides)", (len(appts), len(reg)), (2000, 401))
    keys = Counter(a["patient_id"] for a in appts)
    calc("ch27 placeholder rows", keys["P25-0000"], 1200)
    calc("ch27 merge join stage records / largest bound", (len(appts) + len(reg), keys["P25-0000"] + 1), (2401, 1201))
    calc("ch27 broadcast join stage records", len(appts), 2000)
    calc("ch27 report_static rows-holding files bound (9 groups)", len(rep), 9)
    # F3's input splits: maxPartitionBytes 32768; a line belongs to the split it starts in.
    with open(CH27_EXTRACT, "rb") as fh:
        data = fh.read()
    size, split = len(data), 32768
    starts, pos = [], 0
    for line in data.split(b"\n")[:-1]:
        starts.append((pos, line))
        pos += len(line) + 1
    n_splits = math.ceil(size / split)
    recs, hot = [0] * n_splits, [0] * n_splits
    for i, (p, line) in enumerate(starts):
        if i == 0:
            continue  # the header
        k = p // split
        recs[k] += 1
        hot[k] += line.split(b",")[1] == b"P25-0000"
    calc("ch27 F3 splits (32768 bytes)", (n_splits, size - split * (n_splits - 1)), (6, 4361))
    calc("ch27 F3 records per split", recs, [389, 390, 390, 390, 390, 51])
    calc("ch27 F3 placeholder records per split", hot, [234, 234, 234, 234, 234, 30])
    calc("ch27 F3 lines starting on a split boundary", sum(1 for p, _ in starts if p and p % split == 0), 0)


if __name__ == "__main__":
    which = sys.argv[1:] or ["ch26", "ch27"]
    for w in which:
        if w == "ch26":
            ch26()
        elif w == "ch27":
            ch27()
        else:
            sys.stderr.write("usage: s07_hand_calcs.py ch26|ch27\n")
            sys.exit(2)
    print("hand calculations: %d lines, %s" % (len(RESULTS), "ALL MATCH" if all(RESULTS) else "SOME DIFFER"))
    sys.exit(0 if all(RESULTS) else 1)
