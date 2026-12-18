"""Chapter 34 hand calculations: derivation A of docs/review/B12-CH34-v1-fixtures-and-derivations.md (plain Python,
zoneinfo and decimal; no Spark), run on the generated files and compared with the chapter and the specifications.
Every line prints MATCH or DIFFERS; exit 1 if any differs (report-before-change: nothing is changed).
    python tools/s10_hand_calcs.py ch34
"""
import datetime as dt, hashlib, json, os, re, sys
from decimal import Decimal, ROUND_HALF_UP
from zoneinfo import ZoneInfo
D = "data/healix/ch34"; FAC = "data/healix/ch16/facilities.csv"
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
REASONS = ["columns", "id", "facility", "timestamp", "status", "sequence"]
TS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
def facilities():
    L = open(FAC).read().split("\n")[1:-1]
    return {l.split(",")[0]: (l.split(",")[1], l.split(",")[2]) for l in L}
F = facilities()
def inst(s): return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
# local-date functions (the correct one and the variants)
def ld_zone(fac, s): return inst(s).astimezone(ZoneInfo(F[fac][1])).date()
def ld_utc(fac, s): return inst(s).date()
def ld_sydney(fac, s): return inst(s).astimezone(ZoneInfo("Australia/Sydney")).date()
def ld_fixed(off):
    return lambda fac, s: (inst(s) + dt.timedelta(hours=off[F[fac][1]])).date()
def ld_switch(fac, s):   # Sydney +10 from 2026-04-05 (UTC date), else +11; Brisbane +10
    t = inst(s); off = 10 if F[fac][1] == "Australia/Brisbane" or t.date() >= dt.date(2026, 4, 5) else 11
    return (t + dt.timedelta(hours=off)).date()
LD = {"zone": ld_zone, "utc": ld_utc, "sydney": ld_sydney, "fixed11": ld_fixed({"Australia/Sydney": 11, "Australia/Brisbane": 10}),
      "fixed10": ld_fixed({"Australia/Sydney": 10, "Australia/Brisbane": 10}), "switch": ld_switch}
def reason(f):
    if len(f) != 7: return "columns"
    if f[0] == "": return "id"
    if f[2] not in F: return "facility"
    if not (TS.match(f[3]) and TS.match(f[6])): return "timestamp"
    if f[4] not in STATUSES: return "status"
    if not f[5].isdigit(): return "sequence"
    return None
TIES = []
def canon(d): return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n"
def sha(t): return hashlib.sha256(t.encode() if isinstance(t, str) else t).hexdigest()
def run(files, week_start, ld="zone", latest_by="sequence", quarantine=True, zero_fill=True):
    start = dt.date.fromisoformat(week_start); days = [start + dt.timedelta(days=k) for k in range(7)]
    lines, quar, valid = 0, [], []
    for p in sorted(files, key=os.path.basename):
        name = os.path.basename(p); L = open(p).read().split("\n"); assert L[-1] == ""
        for n, t in enumerate(L[1:-1], start=2):
            f = t.split(","); r = reason(f)
            if r and not quarantine: continue
            lines += 1
            if r: quar.append((name, n, r, t))
            else: valid.append((name, n, f))
    first, dup = {}, 0
    for name, n, f in valid:
        k = (f[0], int(f[5])); c = (f[1], f[2], f[3], f[4])
        if k in first:
            if first[k][2] != c:
                diff = [x for x, a, b in zip(["patient_id", "facility_code", "scheduled_start_utc", "status"], first[k][2], c) if a != b]
                return dict(exit=1, stdout=[f"CONTRACT FAILED: {name}:{n} {f[0]} sequence {f[5]} differs in [{', '.join(diff)}] from {first[k][0]}:{first[k][1]}"])
            dup += 1
        else: first[k] = (name, n, c)
    best = {}
    for name, n, f in valid:
        key = (int(f[5]),) if latest_by == "sequence" else (f[6], int(f[5]))
        if f[0] not in best or key > best[f[0]][0]: best[f[0]] = (key, f)
    superseded = len(first) - len(best)
    ldf = LD[ld]; inweek, outside = [], 0
    for _, f in best.values():
        d = ldf(f[2], f[3])
        if start <= d <= days[-1]: inweek.append((d, f))
        else: outside += 1
    cnt = {}
    for d, f in inweek: cnt[(d, f[2], f[4])] = cnt.get((d, f[2], f[4]), 0) + 1
    if zero_fill: ws = [(d, fc, s, cnt.get((d, fc, s), 0)) for d in days for fc in sorted(F) for s in STATUSES]
    else: ws = sorted((k[0], k[1], k[2], v) for k, v in cnt.items())
    cw = []
    for fc in sorted(F):
        rows = [f for d, f in inweek if f[2] == fc]; c = {s: sum(1 for f in rows if f[4] == s) for s in STATUSES}
        den = c["attended"] + c["did_not_attend"]
        if den and (10000 * c["did_not_attend"]) % den == 0 and (10000 * c["did_not_attend"] // den) % 10 == 5: TIES.append((fc, c["did_not_attend"], den))
        rate = None if den == 0 else (Decimal(100 * c["did_not_attend"]) / Decimal(den)).quantize(Decimal("0.1"), ROUND_HALF_UP)
        cw.append((fc, F[fc][0], len(rows), c["attended"], c["did_not_attend"], c["cancelled"], c["rescheduled"], c["booked"], len({f[1] for f in rows}), rate))
    qt = sorted(quar)
    t_ws = "local_date,facility_code,status,appointments\n" + "".join(f"{d.isoformat()},{fc},{s},{n}\n" for d, fc, s, n in ws)
    t_cw = "facility_code,facility_name,scheduled,attended,did_not_attend,cancelled,rescheduled,booked,patients,dna_rate_pct\n" + \
           "".join(",".join("" if v is None else str(v) for v in r) + "\n" for r in cw)
    t_q = "file,line,reason,text\n" + "".join(f"{a},{b},{c},{d}\n" for a, b, c, d in qt)
    qc = {r: sum(1 for q in quar if q[2] == r) for r in REASONS}
    inputs = [{"file": os.path.basename(p), "lines": open(p).read().count("\n") - 1, "sha256": sha(open(p, "rb").read())} for p in sorted(files + [FAC], key=os.path.basename)]
    man = {"counts": {"appointments": len(inweek), "duplicates": dup, "lines": lines, "outside_week": outside, "quarantined": qc, "superseded": superseded},
           "inputs": inputs,
           "outputs": {"clinic_week": {"rows": len(cw), "sha256": sha(t_cw)}, "quarantine": {"rows": len(qt), "sha256": sha(t_q)}, "weekly_summary": {"rows": len(ws), "sha256": sha(t_ws)}},
           "week": {"end": days[-1].isoformat(), "start": week_start}}
    mb = canon(man); ms = sha(mb); q = len(quar)
    assert lines == q + dup + superseded + len(inweek) + outside
    out = [f"INPUT {len(files)} files; {lines} lines; {q} quarantined; {dup} duplicates; {superseded} superseded",
           f"WEEK {week_start}..{days[-1].isoformat()} {len(inweek)} appointments; {outside} outside the week",
           f"PUBLISHED pack-{ms[:12]} sha256={ms}"]
    return dict(exit=0, stdout=out, rerun_line3=f"UNCHANGED pack-{ms[:12]} sha256={ms}", manifest=mb, manifest_sha=ms, manifest_bytes=len(mb.encode()),
                weekly_summary=t_ws, clinic_week=t_cw, quarantine=t_q,
                ws_sha=sha(t_ws), cw_sha=sha(t_cw), q_sha=sha(t_q), ws_rows=len(ws), cw_rows=len(cw), q_rows=len(qt),
                totals={s: sum(r[3] for r in ws if r[2] == s) for s in STATUSES}, smallest_nonzero=min([r[3] for r in ws if r[3] > 0], default=None))

def files(sub):
    return sorted("%s/%s/%s" % (D, sub, f) for f in os.listdir("%s/%s" % (D, sub)))


PR, DF = files("practice"), files("holdout")
MUT = [p for p in PR if not p.endswith("2026-04-02.csv")] + files("practice-mutation")
EMPTY = [D + "/extract-empty.csv"]
ZPROBE = [("Z-01", "HX-CBD", "2026-10-03T13:30:00Z"), ("Z-02", "HX-CBD", "2026-10-04T13:30:00Z"), ("Z-03", "HX-BNE", "2026-10-04T13:30:00Z"),
          ("Z-04", "HX-PAR", "2026-12-31T13:00:00Z"), ("Z-05", "HX-BLK", "2026-06-30T14:00:00Z"), ("Z-06", "HX-BNE", "2026-12-31T13:59:59Z")]
Z_EXPECT = ["2026-10-03", "2026-10-05", "2026-10-04", "2027-01-01", "2026-07-01", "2026-12-31"]
bad = []


def check(name, got, want):
    ok = got == want
    print("HAND %s %s" % (name, "MATCH" if ok else "DIFFERS: got %r expected %r" % (got, want)))
    if not ok:
        bad.append(name)


def main():
    p, h, e, m = run(PR, "2026-03-30"), run(DF, "2026-04-06"), run(EMPTY, "2026-03-30"), run(MUT, "2026-03-30")
    check("practice-lines", p["stdout"], ["INPUT 8 files; 382 lines; 6 quarantined; 40 duplicates; 165 superseded",
          "WEEK 2026-03-30..2026-04-05 170 appointments; 1 outside the week",
          "PUBLISHED pack-1530d1fc922d sha256=1530d1fc922d5f1ee2e11d981394418292486819d9a49bcc8c3e95c810a6ed65"])
    check("practice-tables", (p["ws_sha"][:8], p["cw_sha"][:8], p["q_sha"][:8], p["manifest_bytes"], p["ws_rows"], p["cw_rows"], p["q_rows"]),
          ("40116b5b", "ee5c42c1", "22713355", 1640, 140, 4, 6))
    check("practice-totals", (p["totals"], p["smallest_nonzero"]), ({"attended": 110, "booked": 5, "cancelled": 14, "did_not_attend": 26, "rescheduled": 15}, 1))
    check("practice-rates", [l.split(",")[-1] for l in p["clinic_week"].splitlines()[1:]], ["17.6", "19.4", "19.4", "20.0"])
    check("invariant-practice", 382, 6 + 40 + 165 + 170 + 1)
    check("holdout-lines", h["stdout"], ["INPUT 8 files; 312 lines; 4 quarantined; 27 duplicates; 138 superseded",
          "WEEK 2026-04-06..2026-04-12 142 appointments; 1 outside the week",
          "PUBLISHED pack-e38909759058 sha256=e389097590583382ca79b4e38c388ac16ec935bb5c7fb3c5719d59f5b94032bd"])
    check("holdout-tables", (h["ws_sha"][:8], h["cw_sha"][:8], h["q_sha"][:8], h["manifest_bytes"]), ("c6b09261", "24ab577e", "1eed6bd1", 1640))
    check("holdout-rates", [l.split(",")[-1] for l in h["clinic_week"].splitlines()[1:]], ["26.1", "28.6", "25.0", "32.1"])
    check("invariant-holdout", 312, 4 + 27 + 138 + 142 + 1)
    check("empty-lines", e["stdout"], ["INPUT 1 files; 0 lines; 0 quarantined; 0 duplicates; 0 superseded",
          "WEEK 2026-03-30..2026-04-05 0 appointments; 0 outside the week",
          "PUBLISHED pack-33497dcbac2d sha256=33497dcbac2dc792923eb50c2e4c14aae2da83a6e648fa9efa29ed929bd73aab"])
    check("empty-tables", (e["ws_sha"][:8], e["cw_sha"][:8], e["q_sha"][:8], e["manifest_bytes"]), ("65cb5e21", "93e9c33e", "2366be8a", 779))
    check("mutation", (m["exit"], m["stdout"]), (1, ["CONTRACT FAILED: extract-2026-04-02.csv:35 A34-0049 sequence 200049 differs in [status] from extract-2026-04-01.csv:5"]))
    check("zprobe", [LD["zone"](f, s).isoformat() for _, f, s in ZPROBE], Z_EXPECT)
    pack = {"d1": "1275566acd66", "d2": "7eab12490772", "d3": "e0f0a4b4e7cc", "n1": "7eab12490772", "n2": "707f3d5c278e",
            "n3": "b82315270471", "x2": "1530d1fc922d", "x2n1": "552d89091bb7", "x2n2": "1530d1fc922d", "x2n3": "e0f0a4b4e7cc"}
    week2 = {"d2": "WEEK 2026-03-30..2026-04-05 162 appointments; 9 outside the week", "n1": "WEEK 2026-03-30..2026-04-05 162 appointments; 9 outside the week",
             "x2n1": "WEEK 2026-03-30..2026-04-05 169 appointments; 2 outside the week"}
    for v, kw in {"d1": dict(latest_by="extracted"), "d2": dict(ld="utc"), "d3": dict(ld="sydney"), "n1": dict(ld="utc"),
                  "n2": dict(quarantine=False), "n3": dict(zero_fill=False), "x2": dict(ld="fixed11"), "x2n1": dict(ld="fixed10"),
                  "x2n2": dict(ld="switch"), "x2n3": dict(ld="sydney")}.items():
        r = run(PR, "2026-03-30", **kw)
        check("variant-%s-pack" % v, "pack-" + r["manifest_sha"][:12], "pack-" + pack[v])
        if v in week2:
            check("variant-%s-week" % v, r["stdout"][1], week2[v])
    n2 = run(PR, "2026-03-30", quarantine=False)
    check("variant-n2-input", n2["stdout"][0], "INPUT 8 files; 376 lines; 0 quarantined; 40 duplicates; 165 superseded")
    n3 = run(PR, "2026-03-30", zero_fill=False)
    check("variant-n3-rows", (n3["ws_rows"], n3["manifest_bytes"]), (80, 1639))
    d2 = run(PR, "2026-03-30", ld="utc")
    check("variant-d2-half", [t for t in d2["clinic_week"].splitlines() if t.startswith("HX-BLK")], ["HX-BLK,Healix Blacktown Clinic,40,26,6,4,4,0,15,18.8"])
    check("tie-18.75", ("HX-BLK", 6, 32) in TIES, True)
    print("HAND SUMMARY differs: %s" % (bad or "none"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
