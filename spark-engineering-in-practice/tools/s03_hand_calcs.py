"""Chapters 14-16 hand calculations: plain Python and decimal.Decimal, no Spark.

Re-derives the specification's expected values from the generated files by the
chapters' own rules and compares each with the value the chapter (or its
fixtures-and-derivations document) states. Independent of Spark: it confirms the
fixtures and the arithmetic, not Spark's behaviour.
    python tools/s03_hand_calcs.py ch14|ch15|ch16
Exit 0 when every value matches, 1 otherwise (report-before-change: a mismatch
is reported, never "fixed" by changing an expected value).
"""
import csv
import os
import re
import sys
from collections import Counter, defaultdict
from decimal import Decimal as D

DATA = os.path.join("data", "healix", "ch11")
FILES = {"normal": "visit-charges.csv", "mutation": "visit-charges-mutation.csv", "empty": "visit-charges-empty.csv"}
FEE_RE = re.compile(r"-?[0-9]{1,6}(\.[0-9]{1,2})?")
DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
RESULTS = []


def check(label, got, want):
    ok = got == want
    RESULTS.append(ok)
    print("%s %s: %s%s" % ("MATCH" if ok else "DIFFERS", label, got, "" if ok else " (chapter: %s)" % (want,)))


def classify(line):
    f = line.split(",")
    if len(f) != 9:
        return "field_count"
    if not FEE_RE.fullmatch(f[5]):
        return "gross_fee"
    if not DATE_RE.fullmatch(f[3]):
        return "visit_date"
    return None  # a clean line under the chapter's rules


def load(mode):
    with open(os.path.join(DATA, FILES[mode]), encoding="utf-8") as fh:
        lines = fh.read().split("\n")[1:-1]
    clean, quarantine = [], defaultdict(list)
    for line in lines:
        reason = classify(line)
        if reason:
            quarantine[reason].append(line.split(",", 1)[0])
        else:
            f = line.split(",")
            clean.append({"visit_id": f[0], "patient_id": f[1], "facility_code": f[2], "visit_date": f[3],
                          "duration_text": f[4] or None, "gross_fee": D(f[5]), "discount": D(f[6]) if f[6] else None,
                          "payer": f[7], "status": f[8]})
    return lines, clean, quarantine


def derive(r, net_from_raw=False):
    d = dict(r)
    d["facility_key"] = r["facility_code"].strip().upper()
    d["duration_min"] = int(r["duration_text"]) if r["duration_text"] and r["duration_text"].isdigit() else None
    d["discount_amt"] = r["discount"] if r["discount"] is not None else D("0.00")
    if net_from_raw:
        d["net_fee"] = r["gross_fee"] - r["discount"] if r["discount"] is not None else None
    else:
        d["net_fee"] = r["gross_fee"] - d["discount_amt"]
    n = d["net_fee"]
    d["fee_band"] = "high" if n is None else ("low" if n < 60 else ("standard" if n < 120 else "high"))
    d["is_billable"] = r["status"] == "attended"
    return d


LOOK = os.path.join("data", "healix", "ch14")


def lookup(name):
    with open(os.path.join(LOOK, name), encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def funding_summary(rows):
    out = {}
    for r in rows:
        if not r["is_billable"]:
            continue
        g = out.setdefault((r["facility_name"], r["funding"]), {"visits": 0, "patients": set(), "gross": D(0),
                                                                "discount": D(0), "net": D(0)})
        g["visits"] += 1
        g["patients"].add(r["patient_id"])
        g["gross"] += r["gross_fee"]
        g["discount"] += r["discount_amt"]
        g["net"] += r["net_fee"]
    return {k: (v["visits"], len(v["patients"]), v["gross"], v["discount"], v["net"]) for k, v in out.items()}


def join(derived, clinics, payers, key="facility_key", how="left"):
    """Plain-Python join: every clinic row matching the key (fan-out allowed), then the payer."""
    by_code = defaultdict(list)
    for c in clinics:
        by_code[c["facility_code"]].append(c)
    pay = {p["payer"]: p for p in payers}
    out = []
    for r in derived:
        matches = by_code.get(r[key], [])
        if not matches and how == "inner":
            continue
        for c in matches or [None]:
            p = pay.get(r["payer"])
            out.append(dict(r, facility_name=c["facility_name"] if c else None,
                            funding=p["funding"] if p else None))
    return out


def ch14():
    _, clean, quarantine = load("normal")
    derived = [derive(r) for r in clean]
    clinics, dup, payers = lookup("clinics.csv"), lookup("clinics-duplicate.csv"), lookup("payers.csv")
    check("clean / quarantined", (len(clean), sum(len(v) for v in quarantine.values())), (11964, 36))
    check("clean rows per facility_key", dict(sorted(Counter(r["facility_key"] for r in derived).items())),
          {"HX-BLK": 2400, "HX-CBD": 7164, "HX-PAR": 2400})
    enriched = join(derived, clinics, payers)
    unmatched = sum(1 for r in enriched if r["facility_name"] is None or r["funding"] is None)
    check("JOIN rows / unmatched / distinct visits",
          (len(enriched), unmatched, len({r["visit_id"] for r in enriched})), (11964, 0, 11964))
    s = funding_summary(enriched)
    B, C, P = "Healix Blacktown Clinic", "Healix City Clinic", "Healix Parramatta Clinic"
    want = {
        (B, "government"): (1329, 1253, D("160567.50"), D("2265.00"), D("158302.50")),
        (B, "insurer"): (443, 443, D("53501.25"), D("757.50"), D("52743.75")),
        (B, "patient"): (443, 443, D("53488.75"), D("757.50"), D("52731.25")),
        (C, "government"): (3956, 2186, D("471042.50"), D("6720.00"), D("464322.50")),
        (C, "insurer"): (1329, 847, D("158510.00"), D("2265.00"), D("156245.00")),
        (C, "patient"): (1329, 847, D("158126.25"), D("2272.50"), D("155853.75")),
        (P, "government"): (1329, 1252, D("158916.25"), D("2257.50"), D("156658.75")),
        (P, "insurer"): (443, 443, D("52866.25"), D("757.50"), D("52108.75")),
        (P, "patient"): (443, 443, D("53003.75"), D("757.50"), D("52246.25")),
    }
    for k in sorted(want):
        check("summary %s|%s" % k, s.get(k), want[k])
    check("sum patients", sum(v[1] for v in s.values()), 8157)
    check("sum visits / gross / discount / net", tuple(sum(v[i] for v in s.values()) for i in (0, 2, 3, 4)),
          (11044, D("1320022.50"), D("18810.00"), D("1301212.50")))
    m = join(derived, dup, payers)
    check("mutation rows / distinct / billable / net",
          (len(m), len({r["visit_id"] for r in m}), sum(1 for r in m if r["is_billable"]),
           sum(r["net_fee"] for r in m if r["is_billable"])), (14364, 11964, 13259, D("1564990.00")))
    raw = Counter(r["facility_code"] for r in derived if r["facility_code"] not in {"HX-BLK", "HX-CBD", "HX-PAR"})
    check("3c raw-code anti-join", dict(raw), {" HX-CBD ": 77, "hx-cbd": 73, " HX-BLK ": 28, " HX-PAR ": 28,
                                              "hx-blk": 25, "hx-par": 24, " hx-cbd ": 1})
    billable = [r for r in derived if r["is_billable"]]
    check("3b fan-out rows / sum net", (len(billable) * 4, 4 * sum(r["net_fee"] for r in billable)),
          (44176, D("5204850.00")))
    st = join(derived, clinics, payers, key="facility_code")
    ss = funding_summary(st)
    check("ex02 starter keys / sum patients", (len(ss), sum(v[1] for v in ss.values())), (12, 8266))
    per_name = Counter()
    for (name, _), v in ss.items():
        per_name[name] += v[0]
    check("ex02 starter per clinic name", (per_name[B], per_name[C], per_name[P]), (2166, 6474, 2167))
    nulls = [v for (name, _), v in ss.items() if name is None]
    check("ex02 starter unmatched billable (visits, gross, discount, net)",
          (sum(v[0] for v in nulls), sum(v[2] for v in nulls), sum(v[3] for v in nulls), sum(v[4] for v in nulls)),
          (237, D("28337.50"), D("405.00"), D("27932.50")))
    check("ex02 starter Blacktown government (visits, patients, net)", ss[(B, "government")][0:2] +
          (ss[(B, "government")][4],), (1301, 1227, D("154948.75")))
    sm = join(derived, dup, payers, key="facility_code")
    check("ex02 starter mutation rows", len(sm), 14311)
    n1 = join(derived, clinics, payers, key="facility_code", how="inner")
    s1 = funding_summary(n1)
    check("ex02 n1 rows / billable / gross / discount / net / patients",
          (len(n1), sum(v[0] for v in s1.values()), sum(v[2] for v in s1.values()), sum(v[3] for v in s1.values()),
           sum(v[4] for v in s1.values()), sum(v[1] for v in s1.values())),
          (11708, 10807, D("1291685.00"), D("18405.00"), D("1273280.00"), 8033))


HIST = os.path.join("data", "healix", "ch15")
HFILES = {"normal": "appointment-status-history.csv", "mutation": "appointment-status-history-mutation.csv",
          "empty": "appointment-status-history-empty.csv"}


def history(mode):
    with open(os.path.join(HIST, HFILES[mode]), encoding="utf-8") as fh:
        return [tuple(line.split(",")) for line in fh.read().split("\n")[1:-1]]


def latest(rows, key=lambda r: (r[2], int(r[3])), reject=True):
    """(current rows, rejected ids): the top of each appointment by key; a top with two statuses rejected."""
    by_id = defaultdict(list)
    for r in rows:
        by_id[r[0]].append(r)
    current, rejected = [], []
    for aid in sorted(by_id):
        rs = by_id[aid]
        top_key = max(key(r) for r in rs)
        top = [r for r in rs if key(r) == top_key]
        if reject and len({r[1] for r in top}) > 1:
            rejected.append(aid)
        else:
            current.extend(top if not reject else top[:1])
    return current, rejected


def ch15():
    names = {"A15-0002": ("did_not_attend", "06:01:00", 3335), "A15-0097": ("did_not_attend", "01:36:00", 2065),
             "A15-0194": ("attended", "09:13:00", 3399), "A15-0388": ("attended", "06:27:00", 2259),
             "A15-0485": ("attended", "11:04:00", 3496), "A15-0679": ("attended", "11:18:00", 2453),
             "A15-0776": ("cancelled", "19:55:00", 3593), "A15-0970": ("attended", "16:09:00", 2647),
             "A15-1067": ("did_not_attend", "21:46:00", 3690), "A15-1261": ("cancelled", "21:00:00", 2841),
             "A15-1358": ("attended", "23:37:00", 3787), "A15-1552": ("did_not_attend", "01:51:00", 3035),
             "A15-1649": ("attended", "08:28:00", 3884), "A15-1843": ("attended", "06:42:00", 3229),
             "A15-1940": ("attended", "10:19:00", 3981)}
    for mode in ("normal", "mutation", "empty"):
        rows = history(mode)
        timed = [r for r in rows if r[2]]
        missing = sorted(r[0] for r in rows if not r[2])
        kept = sorted(set(timed))
        current, rejected = latest(kept)
        want = {"normal": (4018, 6, 7, 4005, 2000, 1996, 4), "mutation": (4018, 6, 7, 4005, 2000, 1996, 4),
                "empty": (0, 0, 0, 0, 0, 0, 0)}[mode]
        check("ch15 %s history rows / missing / duplicates / kept / appointments / current / rejected" % mode,
              (len(rows), len(missing), len(timed) - len(kept), len(kept), len({r[0] for r in rows}),
               len(current), len(rejected)), want)
        if mode == "empty":
            continue
        counts = Counter(r[1] for r in current)
        check("ch15 %s status counts" % mode, dict(sorted(counts.items())),
              {"normal": {"attended": 799, "booked": 665, "cancelled": 266, "did_not_attend": 266},
               "mutation": {"attended": 800, "booked": 665, "cancelled": 266, "did_not_attend": 265}}[mode])
        check("ch15 %s rejected" % mode, rejected, ["A15-0401", "A15-0802", "A15-1203", "A15-1604"])
        check("ch15 %s missing_status_time" % mode, missing,
              ["A15-0331", "A15-0662", "A15-0993", "A15-1324", "A15-1655", "A15-1986"])
        by_id = {r[0]: r for r in current}
        got = {aid: (by_id[aid][1], by_id[aid][2][11:19], int(by_id[aid][3])) for aid in names}
        exp = dict(names)
        if mode == "mutation":
            exp["A15-0002"] = ("attended", "06:01:00", 3335)
        check("ch15 %s 15 named rows" % mode, got, exp)
        if mode == "normal":
            starter, _ = latest(kept, key=lambda r: r[2], reject=False)
            check("ch15 ex02 starter rows / status counts", (len(starter), dict(sorted(Counter(r[1] for r in
                                                                                         starter).items()))),
                  (2018, {"attended": 801, "booked": 673, "cancelled": 270, "did_not_attend": 267, "rescheduled": 7}))
            n2, _ = latest(kept, reject=False)
            check("ch15 ex02 n2 rows / status counts", (len(n2), dict(sorted(Counter(r[1] for r in n2).items()))),
                  (2004, {"attended": 801, "booked": 666, "cancelled": 270, "did_not_attend": 267}))
            c3a, r3a = latest(kept, key=lambda r: r[2])
            check("ch15 3a current / rejected / attended", (len(c3a), len(r3a),
                                                            Counter(r[1] for r in c3a)["attended"]), (1982, 18, 790))
            c3c, r3c = latest(sorted(timed))
            dup_c = [r for r in latest(timed, reject=False)[0]]
            c3c_rows = [r for r in dup_c if r[0] not in r3c]
            check("ch15 3c current / rejected", (len(c3c_rows), len(r3c)), (2003, 4))
    _, clean, _ = load("normal")
    daily = defaultdict(lambda: [0, D("0")])
    for r in clean:
        d = derive(r)
        if d["is_billable"]:
            k = (d["facility_key"], d["visit_date"])
            daily[k][0] += 1
            daily[k][1] += d["net_fee"]
    table = []
    for clinic in sorted({k[0] for k in daily}):
        keys = sorted(k for k in daily if k[0] == clinic)
        ranks = {n: i + 1 for i, n in enumerate(sorted({daily[k][1] for k in keys}, reverse=True))}
        wv, wn = 0, D("0")
        for k in keys:
            wv += daily[k][0]
            wn += daily[k][1]
            table.append((k[0], k[1], daily[k][0], str(daily[k][1]), wv, str(wn), ranks[daily[k][1]]))
    check("ch15 week to date rows / sum visits / sum net", (len(table), sum(t[2] for t in table),
                                                          sum(D(t[3]) for t in table)), (21, 11044, D("1301212.50")))
    want = [("HX-BLK", "2026-04-06", 316, "37482.50", 316, "37482.50", 6),
            ("HX-BLK", "2026-04-08", 317, "37886.25", 949, "113126.25", 1),
            ("HX-BLK", "2026-04-12", 317, "37758.75", 2215, "263777.50", 3),
            ("HX-CBD", "2026-04-09", 946, "111142.50", 3781, "443852.50", 1),
            ("HX-CBD", "2026-04-12", 944, "110760.00", 6614, "776421.25", 6),
            ("HX-PAR", "2026-04-07", 317, "37463.75", 633, "74671.25", 1),
            ("HX-PAR", "2026-04-12", 317, "37247.50", 2215, "261013.75", 4)]
    check("ch15 week to date sample rows (7 of 21, as the chapter's table)",
          [t for t in table if (t[0], t[1]) in {(w[0], w[1]) for w in want}], want)


S16 = os.path.join("data", "healix", "ch16")
TS_RE = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(Z|[+-]\d\d:\d\d)")


def ts16(text):
    """try_to_timestamp with yyyy-MM-dd'T'HH:mm:ssXXX, mirrored: an aware UTC datetime, or None."""
    from datetime import datetime, timezone
    if not text or not TS_RE.fullmatch(text):
        return None
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def sessions16(name, zone_rule="lookup", inner=False, rule3_tz_only=False, wall_clock=False):
    """Section 16.5.9 in plain Python with zoneinfo. Returns (rows read, kept rows, quarantine dict)."""
    from datetime import timedelta, timezone
    from zoneinfo import ZoneInfo
    with open(os.path.join(S16, "facilities.csv"), encoding="utf-8") as fh:
        zones = {ln.split(",")[0]: ln.split(",")[2] for ln in fh.read().split("\n")[1:-1]}
    with open(os.path.join(S16, name), encoding="utf-8") as fh:
        lines = fh.read().split("\n")[1:-1]
    kept, quarantine = [], {}
    for ln in lines:
        sid, fac, channel, sa, ea = ln.split(",")
        fac, sa, ea = fac or None, sa or None, ea or None
        if inner and (fac is None or fac not in zones):
            continue
        su, eu = ts16(sa), ts16(ea)
        tz = zones.get(fac) if fac else None
        if sa is None:
            reason = "missing_start"
        elif (sa is not None and su is None) or (ea is not None and eu is None):
            reason = "bad_time"
        elif (fac is not None or rule3_tz_only) and tz is None:
            reason = "unknown_facility"
        elif eu is not None and eu < su:
            reason = "ends_before_start"
        else:
            reason = None
        if reason:
            quarantine[sid] = reason
            continue
        zone = {"lookup": tz or "Australia/Sydney", "sydney": "Australia/Sydney"}.get(zone_rule, zone_rule)
        if zone.startswith("+"):
            off = timedelta(hours=int(zone[1:3]), minutes=int(zone[4:6]))
            local = (su + off).replace(tzinfo=None)
        else:
            local = su.astimezone(ZoneInfo(zone)).replace(tzinfo=None)
        offset = int((local - su.replace(tzinfo=None)).total_seconds()) // 60
        if eu is None:
            dur = None
        elif wall_clock:
            dur = int((eu.astimezone(ZoneInfo(zone)).replace(tzinfo=None) - local).total_seconds()) // 60
        else:
            dur = int((eu - su).total_seconds()) // 60
        kept.append({"session_id": sid, "facility_code": fac, "report_key": fac or "TELEHEALTH",
                     "started_s": int(su.timestamp()), "local_date": local.date().isoformat(), "local_hour":
                     local.strftime("%Y-%m-%d %H"), "zone": zone, "utc_offset_min": offset, "duration_min": dur})
    return lines, kept, quarantine


def daily16(kept):
    out = defaultdict(lambda: [0, 0, 0, 0])
    for r in kept:
        d = out[(r["report_key"], r["local_date"])]
        d[0] += 1
        d[1] += r["duration_min"] is not None
        d[3] += r["duration_min"] or 0
    for d in out.values():
        d[2] = d[0] - d[1]
    return {k: tuple(v) for k, v in out.items()}


def ch16():
    lines, kept, q = sessions16("sessions.csv")
    check("ch16 normal rows / kept / quarantined", (len(lines), len(kept), len(q)), (2810, 2801, 9))
    check("ch16 quarantine reasons", q, {"S16-9002": "bad_time", "S16-9003": "bad_time", "S16-9004": "bad_time",
                                         "S16-9005": "ends_before_start", "S16-9006": "ends_before_start",
                                         "S16-9007": "unknown_facility", "S16-9008": "unknown_facility",
                                         "S16-9009": "missing_start", "S16-9010": "missing_start"})
    check("ch16 telehealth / open", (sum(r["facility_code"] is None for r in kept),
                                     sum(r["duration_min"] is None for r in kept)), (561, 68))
    by = {r["session_id"]: r for r in kept}
    named = {"S16-0001": ("HX-BNE", "2026-04-01", 600, 17), "S16-0002": ("HX-CBD", "2026-04-02", 660, 24),
             "S16-0005": ("TELEHEALTH", "2026-04-05", 600, 45), "S16-0006": ("HX-CBD", "2026-04-06", 600, 52),
             "S16-0041": ("HX-BNE", "2026-04-06", 600, None), "S16-0109": ("HX-BNE", "2026-04-04", 600, 23),
             "S16-0578": ("HX-CBD", "2026-04-04", 660, 56), "S16-0600": ("TELEHEALTH", "2026-04-05", 600, 10),
             "S16-0845": ("TELEHEALTH", "2026-04-05", 660, 25), "S16-1090": ("TELEHEALTH", "2026-04-05", 600, 40),
             "S16-2665": ("TELEHEALTH", "2026-04-05", 660, None), "S16-9001": ("TELEHEALTH", "2026-04-05", 660, 120)}
    check("ch16 12 named rows (report_key, local_date, utc_offset_min, duration_min)",
          {k: (by[k]["report_key"], by[k]["local_date"], by[k]["utc_offset_min"], by[k]["duration_min"])
           for k in named}, named)
    rep = sorted(r["session_id"] for r in kept if r["local_hour"] == "2026-04-05 02" and r["zone"] == "Australia/Sydney")
    check("ch16 repeated hour", rep, ["S16-0600", "S16-0845", "S16-1090", "S16-2665"])
    table = daily16(kept)
    check("ch16 daily keys / totals", (len(table), tuple(sum(v[i] for v in table.values()) for i in range(4))),
          (35, (2801, 2733, 68, 94338)))
    check("ch16 daily sample rows", {k: table[k] for k in (("HX-BLK", "2026-04-01"), ("HX-BNE", "2026-04-03"),
                                                           ("HX-CBD", "2026-04-04"), ("HX-CBD", "2026-04-05"),
                                                           ("TELEHEALTH", "2026-04-05"))},
          {("HX-BLK", "2026-04-01"): (80, 79, 1, 2764), ("HX-BNE", "2026-04-03"): (80, 79, 1, 2779),
           ("HX-CBD", "2026-04-04"): (80, 78, 2, 2732), ("HX-CBD", "2026-04-05"): (80, 78, 2, 2710),
           ("TELEHEALTH", "2026-04-05"): (81, 79, 2, 2685)})
    _, mk, _ = sessions16("sessions-mutation.csv")
    mt = daily16(mk)
    changed = sorted(k for k in table if table[k] != mt.get(k))
    check("ch16 mutation: changed daily keys", changed, [("HX-CBD", "2026-04-04"), ("HX-CBD", "2026-04-05")])
    check("ch16 mutation: HX-CBD 2026-04-05", mt[("HX-CBD", "2026-04-05")], (81, 79, 2, 2766))
    check("ch16 mutation: HX-CBD 2026-04-04 (chapter: 79 / 77 / 2 / 2676)", mt[("HX-CBD", "2026-04-04")],
          (79, 77, 2, 2676))
    check("ch16 mutation: totals unchanged", tuple(sum(v[i] for v in mt.values()) for i in range(4)),
          (2801, 2733, 68, 94338))
    m578 = {r["session_id"]: r for r in mk}["S16-0578"]
    check("ch16 mutation: S16-0578", (m578["local_date"], m578["utc_offset_min"], m578["duration_min"]),
          ("2026-04-05", 660, 56))
    _, sk, _ = sessions16("sessions.csv", zone_rule="sydney")
    sbn = {r["session_id"]: r for r in sk}
    moved = sorted(k for k in by if by[k]["local_date"] != sbn[k]["local_date"])
    check("ch16 ex02 starter: moved sessions", moved,
          ["S16-0109", "S16-0137", "S16-0633", "S16-0661", "S16-0689", "S16-1129", "S16-1157", "S16-1653",
           "S16-1681", "S16-1709", "S16-1873", "S16-1901", "S16-1929", "S16-1957", "S16-2397", "S16-2453",
           "S16-2481"])
    st = daily16(sk)
    check("ch16 ex02 starter: Brisbane 04-01..04-05 (sessions, ended, minutes)",
          [(st[("HX-BNE", "2026-04-0%d" % d)][0], st[("HX-BNE", "2026-04-0%d" % d)][1],
            st[("HX-BNE", "2026-04-0%d" % d)][3]) for d in range(1, 6)],
          [(77, 76, 2678), (81, 78, 2734), (76, 75, 2643), (80, 79, 2817), (86, 84, 2880)])
    _, k3c, _ = sessions16("sessions.csv")
    from datetime import datetime, timezone
    utc_dates = Counter(datetime.fromtimestamp(r["started_s"], tz=timezone.utc).date().isoformat() != r["local_date"]
                        for r in k3c)
    check("ch16 3c sessions that change day (UTC date)", utc_dates[True], 702)
    _, k3e, _ = sessions16("sessions.csv", zone_rule="+11:00")
    check("ch16 3e sessions that change day / 2026-04-08 sessions",
          (sum(a["local_date"] != b["local_date"] for a, b in zip(kept, k3e)),
           sum(r["local_date"] == "2026-04-08" for r in k3e)), (83, 20))
    _, k3f, _ = sessions16("sessions.csv", wall_clock=True)
    check("ch16 3f S16-9001 minutes / TELEHEALTH 04-05 minutes / total",
          ({r["session_id"]: r for r in k3f}["S16-9001"]["duration_min"], daily16(k3f)[("TELEHEALTH", "2026-04-05")][3],
           sum(r["duration_min"] or 0 for r in k3f)), (60, 2625, 94278))
    l3b, k3b, q3b = sessions16("sessions.csv", inner=True)
    check("ch16 3b kept / quarantined / open / minutes / keys",
          (len(k3b), len(q3b), sum(r["duration_min"] is None for r in k3b), sum(r["duration_min"] or 0 for r in k3b),
           len(daily16(k3b))), (2240, 4, 55, 76433, 28))
    check("ch16 3a != HX-BNE / null-aware", (sum(r["facility_code"] is not None and r["facility_code"] != "HX-BNE"
                                                 for r in kept),
                                             sum(r["facility_code"] is None or r["facility_code"] != "HX-BNE"
                                                 for r in kept)), (1680, 2241))
    _, k8, q8 = sessions16("sessions.csv", rule3_tz_only=True)
    check("ch16 ex01 n8 kept / quarantined / minutes", (len(k8), len(q8), sum(r["duration_min"] or 0 for r in k8)),
          (2240, 570, 76433))


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in CHAPTERS:
        sys.stderr.write("usage: s03_hand_calcs.py %s\n" % "|".join(CHAPTERS))
        return 2
    globals()[sys.argv[1]]()
    print("HAND CALCS %s: %d of %d match the chapter" % ("OK" if all(RESULTS) else "DIFFER", sum(RESULTS), len(RESULTS)))
    return 0 if all(RESULTS) else 1


CHAPTERS = ("ch14", "ch15", "ch16")

if __name__ == "__main__":
    sys.exit(main())
