# tools/w1_derive_ch06_ch07.py
# Independent plain-Python re-derivation (csv + datetime + zoneinfo, no Spark) of the Chapter 6 and
# Chapter 7 expected tables from the fixture files. Run from the workspace root.
# Exit: 0 DERIVATION OK; 1 a derived value differs from the specification table; 2 usage.
import csv, sys
from collections import Counter, defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

# Optional argument ch06 or ch07 derives one chapter only (each chapter's notebook holds only its own fixtures).
if len(sys.argv) > 2 or (len(sys.argv) == 2 and sys.argv[1] not in ("ch06", "ch07")):
    print("usage: python tools/w1_derive_ch06_ch07.py [ch06|ch07]", file=sys.stderr); sys.exit(2)
DO6 = len(sys.argv) == 1 or sys.argv[1] == "ch06"
DO7 = len(sys.argv) == 1 or sys.argv[1] == "ch07"
SYD = ZoneInfo("Australia/Sydney")


def rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def local_date(ts):
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=ZoneInfo("UTC")).astimezone(SYD).date().isoformat()


problems = []
# Chapter 6 (csv module reads both the empty unquoted field and "" as ''; the null/"" distinction
# is a Spark reader matter checked by R6; here A6-017/A6-018 both have no clinic).
def ch06(path, groups, with_self):
    acc, rej = defaultdict(Counter), []
    for r in rows(path):
        ep = r["entry_path"]
        if r["facility_code"].strip() == "":
            rej.append((r["appointment_id"], "missing_facility_code")); continue
        g = groups.get(ep)
        if g is None:
            rej.append((r["appointment_id"], "invalid_entry_path")); continue
        k = (local_date(r["scheduled_start_utc"]), r["facility_code"])
        c = acc[k]; c["records"] += 1; c[g] += 1; c[r["status"]] += 1
        if ep == "self_referral": c["self"] += 1
    cols = ["records", "enquiry", "referral", "existing_patient"] + (["self"] if with_self else []) + \
           ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
    return [(k[0], k[1]) + tuple(acc[k][c] for c in cols) for k in sorted(acc)], rej

V1 = {"enquiry": "enquiry", "referral": "referral", "existing_patient": "existing_patient"}
V2 = dict(V1, self_referral="referral")
summary = []
if DO6:
    t, rej = ch06("data/healix/ch06/intake_extract.csv", V1, False)
    exp = [("2026-03-09", "HX-BLK", 3, 1, 1, 1, 2, 0, 1, 0, 0), ("2026-03-09", "HX-CBD", 3, 1, 1, 1, 1, 1, 0, 0, 1),
           ("2026-03-09", "HX-PAR", 2, 0, 1, 1, 1, 0, 0, 1, 0), ("2026-03-10", "HX-BLK", 3, 1, 1, 1, 1, 1, 0, 0, 1),
           ("2026-03-10", "HX-CBD", 5, 1, 2, 2, 2, 0, 1, 1, 1)]
    if t != exp: problems.append(f"ch06 v1 intake_daily {t}")
    if [i for i, _ in rej] != ["A6-017", "A6-018", "A6-019", "A6-020"]: problems.append(f"ch06 v1 rejected {rej}")
    t2, rej2 = ch06("data/healix/ch06/intake_extract.csv", V2, True)
    exp2 = [e[:6] + (0,) + e[6:] for e in exp] + [("2026-03-10", "HX-PAR", 1, 0, 1, 0, 1, 1, 0, 0, 0, 0)]
    if t2 != exp2: problems.append(f"ch06 v2 intake_daily {t2}")
    if [i for i, _ in rej2] != ["A6-017", "A6-018", "A6-020"]: problems.append(f"ch06 v2 rejected {rej2}")
    summary.append(f"ch06 v1 rows={len(t)} v2 rows={len(t2)}")
if DO7:
    c = Counter(); missing = 0; total = 0
    for r in rows("data/healix/ch07/appointments.csv"):
        if r["status"] != "cancelled": continue
        total += 1
        if r["facility_code"].strip() == "": missing += 1; continue
        c[(local_date(r["scheduled_start_utc"]), r["facility_code"])] += 1
    t7 = sorted((k[0], k[1], n) for k, n in c.items())
    exp7 = [("2026-03-16", "HX-BLK", 2), ("2026-03-16", "HX-CBD", 1), ("2026-03-16", "HX-PAR", 1),
            ("2026-03-17", "HX-BLK", 1), ("2026-03-17", "HX-CBD", 2), ("2026-03-17", "HX-PAR", 1)]
    if t7 != exp7: problems.append(f"ch07 cancellations_daily {t7}")
    if (total, sum(c.values()), missing) != (9, 8, 1): problems.append(f"ch07 reconciliation {total} {sum(c.values())} {missing}")
    summary.append(f"ch07 rows={len(t7)} cancelled={total} reported={sum(c.values())} missing_facility={missing}")
print("; ".join(summary))
for p in problems: print("DERIVATION MISMATCH:", p)
print("DERIVATION OK" if not problems else "DERIVATION FAILED")
sys.exit(1 if problems else 0)
