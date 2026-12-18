"""Independent re-derivation of the Chapter 4 / ex02 expected tables (no Spark).

Method: parse the raw CSV text with the csv module, keeping the token distinction by hand
(an unquoted empty field = null; the two-character "" field = empty string); quarantine rows
whose facility code is null or blank after trim; Sydney date via zoneinfo; one winner per
care request (non-rescheduled first, latest scheduled_start_utc, smallest appointment_id);
flags per the AMB-HX-03 predecessor-link rule; tally per (date, facility). Repeats for the
ex02 mutation (CR-001A/B/C, links cleared on A4-002/A4-003). Exit 0 if every table equals
the chapter/spec tables transcribed below, else 1.
"""
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

SYD = ZoneInfo("Australia/Sydney")
PATH = sys.argv[1] if len(sys.argv) > 1 else "data/healix/ch04/appointments_extract_v2.csv"

DAILY = """2026-03-02 HX-BLK 4 1 2 1 0 0 3 0
2026-03-02 HX-CBD 2 1 1 0 1 0 1 0
2026-03-02 HX-PAR 2 1 1 0 0 1 1 0
2026-03-03 HX-BLK 3 3 1 2 1 0 0 0
2026-03-03 HX-CBD 2 2 0 0 0 1 1 0
2026-03-03 HX-PAR 2 2 0 1 0 0 0 1
2026-03-04 HX-BLK 2 2 0 1 0 0 0 1
2026-03-04 HX-CBD 2 2 0 1 1 0 0 0
2026-03-04 HX-PAR 3 2 1 1 1 0 1 0
2026-03-05 HX-BLK 2 2 0 1 0 0 0 1
2026-03-05 HX-CBD 2 2 0 0 0 0 1 1
2026-03-05 HX-PAR 1 1 0 1 0 0 0 0"""
DAILY_MUT = DAILY.replace("2026-03-02 HX-BLK 4 1 2 1 0 0 3 0", "2026-03-02 HX-BLK 4 3 0 1 0 0 3 0")
ATTRIBUTION = """CR-001 A4-003 2026-03-02 HX-BLK latest_non_rescheduled -
CR-002 A4-005 2026-03-02 HX-CBD latest_non_rescheduled -
CR-003 A4-007 2026-03-02 HX-PAR latest_non_rescheduled -
CR-004 A4-009 2026-03-03 HX-BLK latest_non_rescheduled -
CR-005 A4-010 2026-03-03 HX-CBD fallback_latest_accepted successor_quarantined
CR-006 A4-011 2026-03-03 HX-BLK latest_non_rescheduled -
CR-007 A4-012 2026-03-03 HX-BLK latest_non_rescheduled -
CR-008 A4-013 2026-03-03 HX-CBD latest_non_rescheduled -
CR-009 A4-014 2026-03-03 HX-PAR latest_non_rescheduled -
CR-010 A4-015 2026-03-03 HX-PAR latest_non_rescheduled -
CR-011 A4-017 2026-03-04 HX-PAR latest_non_rescheduled -
CR-012 A4-018 2026-03-04 HX-BLK latest_non_rescheduled -
CR-013 A4-019 2026-03-04 HX-BLK latest_non_rescheduled -
CR-014 A4-020 2026-03-04 HX-CBD latest_non_rescheduled -
CR-015 A4-021 2026-03-04 HX-CBD latest_non_rescheduled -
CR-016 A4-022 2026-03-04 HX-PAR latest_non_rescheduled -
CR-017 A4-023 2026-03-05 HX-BLK latest_non_rescheduled -
CR-018 A4-024 2026-03-05 HX-BLK latest_non_rescheduled -
CR-019 A4-025 2026-03-05 HX-CBD latest_non_rescheduled -
CR-020 A4-026 2026-03-05 HX-CBD fallback_latest_accepted no_successor_observed
CR-021 A4-027 2026-03-05 HX-PAR latest_non_rescheduled -"""
REJECTED = "A4-028 <null> CR-R01\nA4-029 <empty> CR-R02\nA4-030 <empty> CR-005"
CMP_BASE_A = """2026-03-02 HX-BLK 4 4 1 3
2026-03-02 HX-CBD 2 2 1 1
2026-03-02 HX-PAR 2 2 1 1
2026-03-04 HX-PAR 3 3 2 1"""
CMP_MUT_A = CMP_BASE_A.replace("2026-03-02 HX-BLK 4 4 1 3", "2026-03-02 HX-BLK 4 4 3 1")
FALLBACKS_MUT = {("CR-001A", "A4-001", "no_successor_observed"), ("CR-001B", "A4-002", "no_successor_observed"),
                 ("CR-005", "A4-010", "successor_quarantined"), ("CR-020", "A4-026", "no_successor_observed")}


def parse_line(line):
    # fixture rule: no field contains a comma; "" is the only quoted token
    out = []
    for f in line.split(","):
        out.append("" if f == '""' else (None if f == "" else f))
    return out


def load(mutate=False):
    lines = open(PATH, encoding="utf-8").read().split("\n")
    hdr = lines[0].split(",")
    rows = [dict(zip(hdr, parse_line(x))) for x in lines[1:] if x]
    if mutate:
        for r in rows:
            if r["appointment_id"] == "A4-001":
                r["care_request_id"] = "CR-001A"
            if r["appointment_id"] == "A4-002":
                r["care_request_id"], r["rescheduled_from_appointment_id"] = "CR-001B", None
            if r["appointment_id"] == "A4-003":
                r["care_request_id"], r["rescheduled_from_appointment_id"] = "CR-001C", None
    return rows


def derive(rows):
    rejected, accepted = [], []
    for r in rows:
        key = r["facility_code"].strip() if r["facility_code"] is not None else None
        (accepted if key else rejected).append(r)
    for r in accepted:
        utc = datetime.strptime(r["scheduled_start_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        r["date"] = utc.astimezone(SYD).date().isoformat()
        r["utc"] = utc
    by_cr = defaultdict(list)
    for r in accepted:
        by_cr[r["care_request_id"]].append(r)
    winners = {}
    for cr, rs in by_cr.items():
        rs = sorted(rs, key=lambda r: r["appointment_id"])
        rs = sorted(rs, key=lambda r: r["utc"], reverse=True)
        rs = sorted(rs, key=lambda r: 1 if r["status"] == "rescheduled" else 0)
        w = rs[0]
        basis = "latest_non_rescheduled" if w["status"] != "rescheduled" else "fallback_latest_accepted"
        flag = "-"
        if basis.startswith("fallback"):
            acc_ids = {r["appointment_id"] for r in rs}
            hit = any(j["care_request_id"] == cr and j["rescheduled_from_appointment_id"]
                      and j["rescheduled_from_appointment_id"].strip() in acc_ids for j in rejected)
            flag = "successor_quarantined" if hit else "no_successor_observed"
        winners[cr] = (w, basis, flag)
    attr = "\n".join(f"{cr} {w['appointment_id']} {w['date']} {w['facility_code']} {b} {f}"
                     for cr, (w, b, f) in sorted(winners.items()))
    grains = defaultdict(Counter)
    for r in accepted:
        g = grains[(r["date"], r["facility_code"])]
        g["records"] += 1
        g[r["status"]] += 1
        if r["rescheduled_from_appointment_id"] and r["rescheduled_from_appointment_id"].strip():
            g["events"] += 1
    for w, _, _ in winners.values():
        grains[(w["date"], w["facility_code"])]["acr"] += 1
    daily = "\n".join(
        f"{d} {f} {c['records']} {c['acr']} {c['events']} {c['attended']} {c['cancelled']} "
        f"{c['did_not_attend']} {c['rescheduled']} {c['booked']}" for (d, f), c in sorted(grains.items()))
    cmp_a = "\n".join(f"{d} {f} {c['records']} {c['records']} {c['acr']} {c['records'] - c['acr']}"
                      for (d, f), c in sorted(grains.items()) if c["records"] != c["acr"])
    rej = "\n".join(f"{r['appointment_id']} {'<null>' if r['facility_code'] is None else ('<empty>' if r['facility_code'] == '' else r['facility_code'])} {r['care_request_id']}"
                    for r in sorted(rejected, key=lambda r: r["appointment_id"]))
    fallbacks = {(cr, w["appointment_id"], f) for cr, (w, b, f) in winners.items() if b.startswith("fallback")}
    return dict(rows=len(rows), accepted=len(accepted), rejected_n=len(rejected), attr=attr, daily=daily,
                cmp_a=cmp_a, rej=rej, fallbacks=fallbacks, winners=len(winners))


ok = True
b = derive(load())
print("facility_daily (derived):\n" + b["daily"])
for name, got, want in [("facility_daily", b["daily"], DAILY), ("attribution", b["attr"], ATTRIBUTION),
                        ("rejected", b["rej"], REJECTED), ("ex02 (a) baseline", b["cmp_a"], CMP_BASE_A)]:
    print(f"{name} agrees: {got == want}")
    ok &= got == want
print(f"reconciliation input={b['rows']} accepted={b['accepted']} rejected={b['rejected_n']}; winners={b['winners']}")
ok &= (b["rows"], b["accepted"], b["rejected_n"], b["winners"]) == (30, 27, 3, 21)
m = derive(load(mutate=True))
for name, got, want in [("mutated facility_daily", m["daily"], DAILY_MUT), ("ex02 (a) mutated", m["cmp_a"], CMP_MUT_A),
                        ("mutated fallbacks", m["fallbacks"], FALLBACKS_MUT)]:
    print(f"{name} agrees: {got == want}")
    ok &= got == want
print("DERIVATION OK (ch04)" if ok else "DERIVATION MISMATCH (ch04)")
sys.exit(0 if ok else 1)
