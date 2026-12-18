"""S06 plain-Python hand calculations (no Spark): the chapter's expected values from the files' bytes.

    python tools/s06_hand_calcs.py ch23|ch24|ch25
Each line prints CALC <name> got=<x> expected=<y> MATCH|DIFFERS; exit 0 only when every line matches.
The expected values are copied from the chapter masters and specifications (Draft v2); nothing is
recomputed into them (report-before-change).
"""
import csv
import sys
from collections import Counter
from datetime import date, datetime
from zoneinfo import ZoneInfo

RESULTS = []


def calc(name, got, expected):
    ok = got == expected
    RESULTS.append(ok)
    print("CALC %-44s got=%s expected=%s %s" % (name, got, expected, "MATCH" if ok else "DIFFERS"))


def read(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ---- Chapter 23 ------------------------------------------------------------------------------
CH23_FOLDED = """2026-03-16 HX-BLK 17 2 3 2 24|2026-03-16 HX-CBD 14 2 3 1 20|2026-03-16 HX-PAR 12 1 2 1 16|
2026-03-17 HX-BLK 18 2 3 1 24|2026-03-17 HX-CBD 14 2 3 1 20|2026-03-17 HX-PAR 11 2 2 1 16|
2026-03-18 HX-BLK 17 2 3 2 24|2026-03-18 HX-CBD 15 2 2 1 20|2026-03-18 HX-PAR 11 1 3 1 16|
2026-03-19 HX-BLK 18 2 3 1 24|2026-03-19 HX-CBD 15 2 2 1 20|2026-03-19 HX-PAR 11 2 2 1 16|
2026-03-20 HX-BLK 16 2 4 2 24|2026-03-20 HX-CBD 15 2 2 1 20|2026-03-20 HX-PAR 12 1 2 1 16|
2026-03-21 HX-BLK 8 1 2 1 12|2026-03-21 HX-PAR 6 1 1 0 8"""
STATUSES = ("attended", "cancelled", "did_not_attend", "rescheduled")
WEEK = (date(2026, 3, 16), date(2026, 3, 22))


def utc(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=ZoneInfo("UTC"))


def local_date(r, tz):
    return utc(r["scheduled_start_utc"]).astimezone(ZoneInfo(tz)).date()


def report(rows, clinics, key, week=WEEK, extra=None):
    out = Counter()
    for r in rows:
        for c in clinics:
            if c["facility_code"] != r["facility_code"]:
                continue
            d = key(r, c)
            if week[0] <= d <= week[1] and (extra is None or extra(r)):
                out[(d.isoformat(), r["facility_code"], c["facility_name"], r["status"])] += 1
    return out


def diff(a, b):
    """B2: rows of a not in b, rows of b not in a; rows are (date, code, name, status, appointments) tuples."""
    ra, rb = Counter(k + (v,) for k, v in a.items()), Counter(k + (v,) for k, v in b.items())
    return sum((ra - rb).values()), sum((rb - ra).values())


def ch23():
    rows = read("data/healix/ch23/appointments-2026-03.csv")
    clinics = read("data/healix/ch14/clinics.csv")
    dup = read("data/healix/ch14/clinics-duplicate.csv")
    loc = lambda r, c: local_date(r, c["timezone"])  # noqa: E731
    utcd = lambda r, c: utc(r["scheduled_start_utc"]).date()  # noqa: E731
    calc("extract rows / distinct ids", (len(rows), len({r["appointment_id"] for r in rows})), (1280, 1280))
    rep = report(rows, clinics, loc)
    calc("A3 report rows / total", (len(rep), sum(rep.values())), (67, 320))
    by = Counter()
    for k, v in rep.items():
        by[k[3]] += v
    calc("A3 by status", tuple(by[s] for s in STATUSES), (230, 29, 42, 19))
    folded = {}
    for k, v in rep.items():
        folded.setdefault((k[0], k[1]), Counter())[k[3]] += v
    got = "|".join("%s %s %s %d" % (d, f, " ".join(str(c[s]) for s in STATUSES), sum(c.values()))
                   for (d, f), c in sorted(folded.items()))
    calc("A3 folded table = Section 23.3 table", got == CH23_FOLDED.replace("\n", ""), True)
    dates = Counter(local_date(r, "Australia/Sydney").isoformat() for r in rows)
    calc("layout dates / rows", (len(dates), sum(dates.values())), (24, 1280))
    calc("layout rows per date (weekday, Saturday)", sorted(set(dates.values())), [20, 60])
    week_dates = [d for d in dates if WEEK[0].isoformat() <= d <= WEEK[1].isoformat()]
    calc("layout week dates (files read) / rows", (len(week_dates), sum(dates[d] for d in week_dates)), (6, 320))
    # Section 23.5.8: maxSplitBytes and the packing of the week's six files (recorded only, RA-7).
    open_cost, max_part, par = 4 * 1024 * 1024, 128 * 1024 * 1024, 2
    bytes_per_core = (107683 + open_cost) // par
    calc("extract split size = openCostInBytes (1 task)", min(max_part, max(open_cost, bytes_per_core)), open_cost)
    # 3a whole month
    month = report(rows, clinics, loc, (date(2026, 3, 1), date(2026, 3, 31)))
    calc("3a month rows / total", (len(month), sum(month.values())), (264, 1280))
    # 3b did_not_attend
    dna = report(rows, clinics, loc, extra=lambda r: r["status"] == "did_not_attend")
    calc("3b rows / total", (len(dna), sum(dna.values())), (17, 42))
    calc("3b month did_not_attend (CSV scan rows)", sum(1 for r in rows if r["status"] == "did_not_attend"), 166)
    # 3d UTC instant range
    lo, hi = datetime(2026, 3, 15, 13, tzinfo=ZoneInfo("UTC")), datetime(2026, 3, 22, 13, tzinfo=ZoneInfo("UTC"))
    calc("3d rows in UTC range (CSV scan rows)", sum(1 for r in rows if lo <= utc(r["scheduled_start_utc"]) < hi), 320)
    calc("3d Sydney wall clock of the bounds", (lo.astimezone(ZoneInfo("Australia/Sydney")).strftime("%Y-%m-%d %H:%M"),
                                                hi.astimezone(ZoneInfo("Australia/Sydney")).strftime("%Y-%m-%d %H:%M")),
         ("2026-03-16 00:00", "2026-03-23 00:00"))
    # 3f mutation without the stop
    a3f = report(rows, dup, loc)
    calc("3f A3 rows / total", (len(a3f), sum(a3f.values())), (91, 452))
    lay = [dict(r, report_date=loc(r, c), _n=c["facility_name"]) for r in rows for c in dup
           if c["facility_code"] == r["facility_code"]]
    calc("3f layout rows / week rows", (len(lay), sum(1 for x in lay if WEEK[0] <= x["report_date"] <= WEEK[1])),
         (1808, 452))
    a4f = report(lay, dup, lambda r, c: r["report_date"])
    calc("3f A4 total", sum(a4f.values()), 716)
    calc("3f B2 missing / extra", diff(a3f, a4f), (48, 48))
    # n4: both reports keyed on the UTC date
    n4 = report(rows, clinics, utcd)
    calc("n4 rows / total", (len(n4), sum(n4.values())), (70, 320))
    udates = Counter(utc(r["scheduled_start_utc"]).date().isoformat() for r in rows)
    calc("n4 / ex02 layout dates; first date", (len(udates), min(udates)), (28, "2026-03-01"))
    uweek = [d for d in udates if WEEK[0].isoformat() <= d <= WEEK[1].isoformat()]
    calc("n4 / ex02 week files / rows", (len(uweek), sum(udates[d] for d in uweek)), (7, 320))
    # ex02 starter: layout by UTC date, extract report correct
    calc("ex02 B2 missing / extra", diff(rep, n4), (43, 46))
    # ex02 n1: widen by one day each end over the UTC layout
    wide = [d for d in udates if "2026-03-15" <= d <= "2026-03-23"]
    calc("ex02 n1 files / rows", (len(wide), sum(udates[d] for d in wide)), (9, 407))
    return rep


# ---- Chapter 24 ------------------------------------------------------------------------------
CH24_FIRST5 = (("P23-0001", 3, "A23-1200", "2026-03-26T02:00:00Z", "attended", "HX-PAR"),
               ("P23-0002", 3, "A23-1143", "2026-03-25T21:40:00Z", "attended", "HX-BLK"),
               ("P23-0003", 3, "A23-1086", "2026-03-24T22:40:00Z", "attended", "HX-BLK"),
               ("P23-0004", 3, "A23-1029", "2026-03-23T23:40:00Z", "did_not_attend", "HX-BLK"),
               ("P23-0005", 3, "A23-0972", "2026-03-23T00:40:00Z", "attended", "HX-BLK"))
CH24_P8 = ("P23-0008", 4, "A23-1201", "2026-03-26T21:00:00Z", "attended", "HX-BLK")


def latest(rows, how="window"):
    """The report rows (patient, n, id, start, status, clinic) by one of the three tie rules."""
    by = {}
    for r in rows:
        by.setdefault(r["patient_id"], []).append(r)
    out = []
    for p, rs in by.items():
        if how == "independent":  # ex02 starter: four independent maxima
            out.append((p, len(rs), max(r["appointment_id"] for r in rs), max(r["scheduled_start_utc"] for r in rs),
                        max(r["status"] for r in rs), max(r["facility_code"] for r in rs)))
            continue
        if how == "status-first":  # ex02 n1: max(struct(status, start, id, clinic))
            b = max(rs, key=lambda r: (r["status"], r["scheduled_start_utc"], r["appointment_id"], r["facility_code"]))
            out.append((p, len(rs), b["appointment_id"], b["scheduled_start_utc"], b["status"], b["facility_code"]))
            continue
        top = max(r["scheduled_start_utc"] for r in rs)
        tied = [r for r in rs if r["scheduled_start_utc"] == top]
        chosen = tied if how == "join" else [max(tied, key=lambda r: r["appointment_id"])]
        out += [(p, len(rs), b["appointment_id"], b["scheduled_start_utc"], b["status"], b["facility_code"])
                for b in chosen]
    return out


def rdiff(a, b):
    ca, cb = Counter(a), Counter(b)
    return sum((ca - cb).values()), sum((cb - ca).values())


def fol(rep):
    c = sum(1 for r in rep if r[4] == "cancelled")
    d = sum(1 for r in rep if r[4] == "did_not_attend")
    return (c + d, c, d)


def ch24():
    path = "data/healix/ch23/appointments-2026-03.csv"
    rows = read(path)
    calc("extract rows / ids / patients", (len(rows), len({r["appointment_id"] for r in rows}),
                                           len({r["patient_id"] for r in rows})), (1280, 1280, 400))
    per = Counter(Counter(r["patient_id"] for r in rows).values())
    calc("patients with 3 / 4 appointments", (per[3], per[4]), (320, 80))
    starts = Counter((r["patient_id"], r["scheduled_start_utc"]) for r in rows)
    calc("ties at any instant (normal)", sum(1 for v in starts.values() if v > 1), 0)
    rep = latest(rows)
    calc("report rows / sum appointments", (len(rep), sum(r[1] for r in rep)), (400, 1280))
    calc("checksum (sum of last id numbers)", sum(int(r[2][4:]) for r in rep), 432200)
    st = Counter(r[4] for r in rep)
    calc("last status att/canc/dna/resch", (st["attended"], st["cancelled"], st["did_not_attend"], st["rescheduled"]),
         (287, 36, 52, 25))
    fc = Counter(r[5] for r in rep)
    calc("last clinic BLK/CBD/PAR", (fc["HX-BLK"], fc["HX-CBD"], fc["HX-PAR"]), (168, 120, 112))
    calc("follow-ups (n, cancelled, did_not_attend)", fol(rep), (88, 36, 52))
    srt = sorted(rep)
    calc("first five rows = Section 24.3", tuple(srt[:5]) == CH24_FIRST5, True)
    calc("P23-0008 row = Section 24.3", [r for r in rep if r[0] == "P23-0008"] == [CH24_P8], True)
    calc("aggregate (struct max) = window", rdiff(latest(rows), rep), (0, 0))
    calc("join-back = window (no tie)", rdiff(latest(rows, "join"), rep), (0, 0))
    # Section 24.5.5: 64 KiB splits; a line belongs to the split in which it starts
    body = open(path, "rb").read()
    offs, pos = [], body.index(b"\n") + 1
    while pos < len(body):
        offs.append(pos)
        pos = body.index(b"\n", pos) + 1
    recs = body.decode("utf-8").split("\n")[1:-1]
    s0 = [recs[i] for i, o in enumerate(offs) if o < 65536]
    s1 = [recs[i] for i, o in enumerate(offs) if o >= 65536]
    calc("3b splits records", (len(s0), len(s1)), (779, 501))
    calc("3b splits distinct patients", (len({r.split(",")[1] for r in s0}), len({r.split(",")[1] for r in s1})),
         (400, 400))
    calc("3b no line starts at byte 65536", 65536 in offs, False)
    calc("3b aggregate shuffle records (sum of distinct per task)", len({r.split(",")[1] for r in s0})
         + len({r.split(",")[1] for r in s1}), 800)
    # n1: the window without the row-number filter
    by = Counter(r["patient_id"] for r in rows)
    calc("n1 rows / sum appointments", (len(rows), sum(by[r["patient_id"]] for r in rows)), (1280, 4160))
    n1 = [(r["patient_id"], by[r["patient_id"]], r["appointment_id"], r["scheduled_start_utc"], r["status"],
           r["facility_code"]) for r in rows]
    calc("n1 B2 missing / extra (A4 vs A3)", rdiff(n1, rep), (880, 0))
    calc("n1 follow-ups", fol(n1), (282, 116, 166))
    # 3f: the tie file without T1's stop
    tie = read("data/healix/ch24/appointments-2026-03-tie.csv")
    tstarts = Counter((r["patient_id"], r["scheduled_start_utc"]) for r in tie)
    top = {}
    for r in tie:
        top[r["patient_id"]] = max(top.get(r["patient_id"], ""), r["scheduled_start_utc"])
    tl = sorted((p, s, n) for (p, s), n in tstarts.items() if n > 1 and s == top[p])
    calc("mutation ties at the latest start", tl, [("P23-0008", "2026-03-18T02:20:00Z", 2)])
    w3f = latest(tie)
    calc("3f window P23-0008", [r[2:4] for r in w3f if r[0] == "P23-0008"], [("A23-1201", "2026-03-18T02:20:00Z")])
    calc("3f B1 missing / extra", rdiff(w3f, rep), (1, 1))
    j3f = latest(tie, "join")
    calc("3f join-back rows; B3 missing / extra", (len(j3f),) + rdiff(w3f, j3f), (401, 0, 1))
    # ex02: independent maxima
    ind = latest(rows, "independent")
    ref = {r[0]: r for r in rep}
    calc("ex02 A4 rows / sum / checksum", (len(ind), sum(r[1] for r in ind), sum(int(r[2][4:]) for r in ind)),
         (400, 1280, 432200))
    calc("ex02 wrong status / clinic rows", (sum(1 for r in ind if r[4] != ref[r[0]][4]),
                                             sum(1 for r in ind if r[5] != ref[r[0]][5])), (192, 212))
    calc("ex02 B2 missing / extra", rdiff(rep, ind), (306, 306))
    si = Counter(r[4] for r in ind)
    calc("ex02 A4 statuses", (si["attended"], si["cancelled"], si["did_not_attend"], si["rescheduled"]),
         (119, 66, 138, 77))
    fi = Counter(r[5] for r in ind)
    calc("ex02 A4 clinics", (fi["HX-BLK"], fi["HX-CBD"], fi["HX-PAR"]), (12, 108, 280))
    calc("ex02 A4 follow-ups", fol(ind), (204, 66, 138))
    sf = latest(rows, "status-first")
    calc("ex02 n1 statuses = starter's", Counter(r[4] for r in sf) == si, True)
    return rep


# ---- Chapter 25 ------------------------------------------------------------------------------
CH25_REPORT = {("HX-BLK", "yes"): 200, ("HX-BLK", "no"): 66, ("HX-BLK", "unknown"): 400,
               ("HX-CBD", "yes"): 200, ("HX-CBD", "no"): 67, ("HX-CBD", "unknown"): 400,
               ("HX-PAR", "yes"): 200, ("HX-PAR", "no"): 67, ("HX-PAR", "unknown"): 400}
CH25_EX02 = {("HX-BLK", "no"): 33, ("HX-BLK", "unknown"): 300, ("HX-BLK", "yes"): 167,
             ("HX-CBD", "no"): 33, ("HX-CBD", "unknown"): 300, ("HX-CBD", "yes"): 167,
             ("HX-PAR", "no"): 34, ("HX-PAR", "unknown"): 300, ("HX-PAR", "yes"): 166}


def consent(appts, reg, salt_a=None, salt_r=None, left=False):
    """The report of an inner (or left) join on patient_id (and a salt when given) as a dict."""
    by_key = {}
    for p in reg:
        for s in (salt_r(p) if salt_r else [None]):
            by_key.setdefault((p["patient_id"], s), []).append(p)
    out = Counter()
    for a in appts:
        hits = by_key.get((a["patient_id"], salt_a(a) if salt_a else None), [])
        for p in hits:
            out[(a["facility_code"], p["sms_consent"])] += 1
        if left and not hits:
            out[(a["facility_code"], None)] += 1
    return dict(out)


def ch25():
    appts = read("data/healix/ch25/appointments-2026-04.csv")
    reg = read("data/healix/ch25/patients.csv")
    orphan = read("data/healix/ch25/appointments-2026-04-orphan.csv")
    calc("extract rows / distinct ids", (len(appts), len({a["appointment_id"] for a in appts})), (2000, 2000))
    calc("register rows / distinct ids", (len(reg), len({p["patient_id"] for p in reg})), (401, 401))
    c = Counter(p["sms_consent"] for p in reg)
    calc("register consent yes/no/unknown", (c["yes"], c["no"], c["unknown"]), (300, 100, 1))
    keys = Counter(a["patient_id"] for a in appts)
    calc("keys / hot key / its rows", (len(keys), keys.most_common(1)[0]), (401, ("P25-0000", 1200)))
    calc("every other key has 2 rows", sorted(set(v for k, v in keys.items() if k != "P25-0000")), [2])
    ids = {p["patient_id"] for p in reg}
    calc("orphans normal", [(a["appointment_id"], a["patient_id"]) for a in appts if a["patient_id"] not in ids], [])
    calc("orphans mutation", [(a["appointment_id"], a["patient_id"]) for a in orphan if a["patient_id"] not in ids],
         [("A25-0005", "P25-0401")])
    calc("mutation lines differing", sum(1 for a, b in zip(appts, orphan) if a != b), 1)
    rep = consent(appts, reg)
    calc("report rows / sum", (len(rep), sum(rep.values())), (9, 2000))
    calc("report = Section 25.3 table", rep == CH25_REPORT, True)
    calc("smallest cell", min(rep.values()), 66)
    hot = keys["P25-0000"]
    calc("merge join exchanges (appointments, register)", (len(appts), len(reg)), (2000, 401))
    calc("merge join stage records / hot lower bound", (len(appts) + len(reg), hot + 1), (2401, 1201))
    calc("isolate rest-branch exchanges", (len(appts) - hot, len(reg) - 1), (800, 400))
    calc("broadcast report exchange (groups, one task)", len(rep), 9)
    sal = lambda a: int(a["source_sequence"]) % 4  # noqa: E731
    hot_salts = Counter(sal(a) for a in appts if a["patient_id"] == "P25-0000")
    calc("salted placeholder rows per salt", sorted(hot_salts.items()), [(0, 300), (1, 300), (2, 300), (3, 300)])
    calc("salted register exchange / join stage", (len(reg) * 4, len(appts) + len(reg) * 4), (1604, 3604))
    calc("salted report (3d) = Section 25.3", consent(appts, reg, sal, lambda p: range(4)) == CH25_REPORT, True)
    ex02 = consent(appts, reg, sal, lambda p: range(1, 5))
    calc("ex02 starter sum / cells", (sum(ex02.values()), ex02 == CH25_EX02), (1500, True))
    calc("ex02 n1 register exchange (0..4)", len(reg) * 5, 2005)
    calc("ex02 n2 (+1 both 1..4) sum", sum(consent(appts, reg, lambda a: sal(a) + 1, lambda p: range(1, 5)).values()),
         2000)
    n1 = dict(Counter(rep) + Counter({(f, "unknown"): 400 for f in ("HX-BLK", "HX-CBD", "HX-PAR")}))
    calc("ex01 n1 sum (rest branch keeps the hot key)", sum(n1.values()), 3200)
    calc("ex01 n2 sum (register salt 0 only)", sum(consent(appts, reg, sal, lambda p: [0]).values()), 500)
    m = consent(orphan, reg)
    calc("3f sum / HX-PAR yes", (sum(m.values()), m.get(("HX-PAR", "yes"))), (1999, 199))
    left = consent(orphan, reg, left=True)
    calc("3f left join: HX-PAR null", (len(left), left.get(("HX-PAR", None))), (10, 1))
    size = len(open("data/healix/ch25/appointments-2026-04.csv", "rb").read())
    calc("one split (bytes < 128 MiB)", (size, size < 128 * 1024 * 1024), (168201, True))


def expected_rows():
    """The 67 expected rows (Section 23.3; S1 of the application), printed for the listing."""
    rep = ch23()
    for k in sorted(rep):
        print("ROW", k + (rep[k],))


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else ""
    if which == "ch23":
        ch23()
    elif which == "ch24":
        ch24()
    elif which == "ch25":
        ch25()
    elif which == "ch23-rows":
        expected_rows()
    else:
        print("usage: s06_hand_calcs.py ch23|ch24|ch25")
        sys.exit(2)
    print("HAND CALCS %s: %d/%d MATCH" % (which, sum(RESULTS), len(RESULTS)))
    sys.exit(0 if all(RESULTS) else 1)
