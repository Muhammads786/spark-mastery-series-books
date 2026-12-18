"""Chapters 11-13 hand calculations: plain Python and decimal.Decimal, no Spark.

Re-derives the specification's expected values from the generated files
(data/healix/ch11/...) by the chapters' own rules -- classify (Section 11.5.6),
the six derivations (Section 12.5.9) and the aggregations (Section 13.5.7) --
and compares each with the value the chapter states. Independent of Spark: it
confirms the fixture and the arithmetic, not Spark's behaviour.
    python tools/s02_hand_calcs.py ch11|ch12|ch13
Exit 0 when every value matches, 1 otherwise (report-before-change: a mismatch
is reported, never "fixed" by changing an expected value).
"""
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


def ch11():
    for mode in ("normal", "mutation", "empty"):
        lines, clean, q = load(mode)
        print("-- %s" % mode)
        nq = sum(len(v) for v in q.values())
        check("%s reconciliation" % mode, "%d = %d + %d" % (len(lines), len(clean), nq),
              {"normal": "12000 = 11964 + 36", "mutation": "12000 = 11963 + 37", "empty": "0 = 0 + 0"}[mode])
        if mode == "empty":
            continue
        check("%s quarantine field_count/gross_fee/visit_date" % mode,
              tuple(len(q[r]) for r in ("field_count", "gross_fee", "visit_date")),
              (12, 12, 12) if mode == "normal" else (12, 13, 12))
        nulls = {c: sum(1 for r in clean if r[c] is None) for c in ("discount", "duration_text")}
        check("%s clean nulls discount/duration_text" % mode, (nulls["discount"], nulls["duration_text"]), (1087, 56))
        st, pa = Counter(r["status"] for r in clean), Counter(r["payer"] for r in clean)
        check("%s attended/did_not_attend" % mode, (st["attended"], st["did_not_attend"]),
              (11044, 920) if mode == "normal" else (11043, 920))
        check("%s MEDICARE/PRIVATE/DVA/SELF" % mode, tuple(pa[p] for p in ("MEDICARE", "PRIVATE", "DVA", "SELF")),
              (4764 if mode == "normal" else 4763, 2400, 2400, 2400))
        check("%s gross_fee range" % mode, (str(min(r["gross_fee"] for r in clean)),
                                            str(max(r["gross_fee"] for r in clean))), ("45.00", "193.75"))
        if mode == "normal":
            per_day = Counter(r["visit_date"] for r in clean)
            check("normal clean rows per day 06..12 Apr", [per_day["2026-04-%02d" % d] for d in range(6, 13)],
                  [1709, 1710, 1709, 1709, 1709, 1709, 1709])
            # ex02 starter (no corrupt-record column): every line kept, defective fields null.
            starter_nulls = Counter()
            for line in lines:
                f = (line.split(",") + [""])[:9]
                starter_nulls["gross_fee"] += not FEE_RE.fullmatch(f[5])
                starter_nulls["visit_date"] += not DATE_RE.fullmatch(f[3])
                starter_nulls["status"] += f[8] == ""
                starter_nulls["discount"] += f[6] == ""
                starter_nulls["duration_text"] += f[4] == ""
            check("ex02 starter nulls gross_fee/visit_date/status/discount/duration_text",
                  tuple(starter_nulls[c] for c in ("gross_fee", "visit_date", "status", "discount", "duration_text")),
                  (12, 12, 12, 1090, 56))


def ch12():
    want = {"normal": dict(keys=(2400, 7164, 2400), changed=256, dur=(116, 409592, 11848), disc=(1087, 2717, 8160),
                           money=(D("1428180.00"), D("20377.50"), D("1407802.50")), bands=(1377, 4785, 5802),
                           bill=(11044, 920), starter_net=D("1278106.25"), starter_bands=(1269, 4349, 6346)),
            "mutation": dict(keys=(2399, 7164, 2400), changed=256, dur=(116, 409541, 11847), disc=(1087, 2717, 8159),
                             money=(D("1428111.25"), D("20377.50"), D("1407733.75")), bands=(1377, 4784, 5802),
                             bill=(11043, 920), starter_net=D("1278037.50"), starter_bands=(1269, 4348, 6346))}
    for mode in ("normal", "mutation"):
        _, clean, _ = load(mode)
        rows = [derive(r) for r in clean]
        w = want[mode]
        print("-- %s" % mode)
        k = Counter(r["facility_key"] for r in rows)
        check("%s facility_key BLK/CBD/PAR" % mode, (k["HX-BLK"], k["HX-CBD"], k["HX-PAR"]), w["keys"])
        check("%s changed" % mode, sum(1 for r in rows if r["facility_code"] != r["facility_key"]), w["changed"])
        dur = [r["duration_min"] for r in rows if r["duration_min"] is not None]
        check("%s duration_min nulls/sum/n" % mode, (len(rows) - len(dur), sum(dur), len(dur)), w["dur"])
        check("%s discount null/>0/NOT(>0)" % mode,
              (sum(1 for r in rows if r["discount"] is None), sum(1 for r in rows if r["discount"] and r["discount"] > 0),
               sum(1 for r in rows if r["discount"] is not None and not r["discount"] > 0)), w["disc"])
        check("%s sum gross/discount_amt/net" % mode,
              (sum(r["gross_fee"] for r in rows), sum(r["discount_amt"] for r in rows), sum(r["net_fee"] for r in rows)),
              w["money"])
        b = Counter(r["fee_band"] for r in rows)
        check("%s bands low/standard/high" % mode, (b["low"], b["standard"], b["high"]), w["bands"])
        check("%s billable true/false" % mode, (sum(r["is_billable"] for r in rows),
                                                 sum(not r["is_billable"] for r in rows)), w["bill"])
        s = [derive(r, net_from_raw=True) for r in clean]
        check("%s ex02 starter net sum" % mode, sum(r["net_fee"] for r in s if r["net_fee"] is not None),
              w["starter_net"])
        sb = Counter(r["fee_band"] for r in s)
        check("%s ex02 starter bands" % mode, (sb["low"], sb["standard"], sb["high"]), w["starter_bands"])
        if mode == "normal":
            swapped = Counter("standard" if r["net_fee"] < 120 else ("low" if r["net_fee"] < 60 else "high") for r in rows)
            check("3c branches swapped low/standard/high", (swapped["low"], swapped["standard"], swapped["high"]),
                  (0, 6162, 5802))
            n3 = Counter("low" if r["net_fee"] is None else r["fee_band"] for r in s)
            check("ex02 n3 null->low low/standard/high", (n3["low"], n3["standard"], n3["high"]), (2356, 4349, 5259))


def agg(rows, key):
    out = defaultdict(lambda: [0, set(), D(0), D(0), D(0), 0, 0])
    for r in rows:
        g = out[key(r)]
        g[0] += 1
        g[1].add(r["patient_id"])
        g[2] += r["gross_fee"]
        g[3] += r["discount_amt"]
        g[4] += r["net_fee"]
        if r["duration_min"] is not None:
            g[5] += r["duration_min"]
            g[6] += 1
    return {k: (v[0], len(v[1]), v[2], v[3], v[4], v[5], v[6]) for k, v in out.items()}


def ch13():
    table = {
        ("HX-BLK", "DVA"): (443, 443, D("53560.00"), D("757.50"), D("52802.50"), 15221, 441),
        ("HX-BLK", "MEDICARE"): (886, 886, D("107007.50"), D("1507.50"), D("105500.00"), 32474, 878),
        ("HX-BLK", "PRIVATE"): (443, 443, D("53501.25"), D("757.50"), D("52743.75"), 10731, 438),
        ("HX-BLK", "SELF"): (443, 443, D("53488.75"), D("757.50"), D("52731.25"), 17280, 437),
        ("HX-CBD", "DVA"): (1329, 847, D("158190.00"), D("2265.00"), D("155925.00"), 42733, 1316),
        ("HX-CBD", "MEDICARE"): (2627, 1686, D("312852.50"), D("4455.00"), D("308397.50"), 80927, 2603),
        ("HX-CBD", "PRIVATE"): (1329, 847, D("158510.00"), D("2265.00"), D("156245.00"), 51576, 1317),
        ("HX-CBD", "SELF"): (1329, 847, D("158126.25"), D("2272.50"), D("155853.75"), 49155, 1311),
        ("HX-PAR", "DVA"): (443, 443, D("53028.75"), D("757.50"), D("52271.25"), 15603, 439),
        ("HX-PAR", "MEDICARE"): (886, 886, D("105887.50"), D("1500.00"), D("104387.50"), 22439, 879),
        ("HX-PAR", "PRIVATE"): (443, 443, D("52866.25"), D("757.50"), D("52108.75"), 22163, 439),
        ("HX-PAR", "SELF"): (443, 443, D("53003.75"), D("757.50"), D("52246.25"), 17726, 438),
    }
    for mode in ("normal", "mutation"):
        lines, clean, q = load(mode)
        rows = [derive(r) for r in clean]
        bill = [r for r in rows if r["is_billable"]]
        print("-- %s" % mode)
        groups = agg(bill, lambda r: (r["facility_key"], r["payer"]))
        want = dict(table)
        if mode == "mutation":
            want[("HX-BLK", "MEDICARE")] = (885, 885, D("106938.75"), D("1507.50"), D("105431.25"), 32423, 877)
        check("%s 12-group table" % mode, groups == want, True)
        clinics = {k: v[:5] for k, v in agg(bill, lambda r: r["facility_key"]).items()}
        check("%s HX-BLK clinic line" % mode, clinics["HX-BLK"],
              (2215, 1835, D("267557.50"), D("3780.00"), D("263777.50")) if mode == "normal"
              else (2214, 1835, D("267488.75"), D("3780.00"), D("263708.75")))
        wk = agg(bill, lambda r: "week")["week"]
        check("%s week billable gross/discount/net/patients/duration" % mode, wk[:7],
              (11044, 2503, D("1320022.50"), D("18810.00"), D("1301212.50"), 378028, 10936) if mode == "normal"
              else (11043, 2503, D("1319953.75"), D("18810.00"), D("1301143.75"), 377977, 10935))
        check("%s sum of group patients" % mode, sum(v[1] for v in groups.values()),
              8657 if mode == "normal" else 8656)
        nq = sum(len(v) for v in q.values())
        check("%s R4" % mode, "%d = %d + %d + %d" % (len(lines), len(bill), len(rows) - len(bill), nq),
              "12000 = 11044 + 920 + 36" if mode == "normal" else "12000 = 11043 + 920 + 37")
        starter = agg(bill, lambda r: (r["facility_code"], r["payer"]))
        check("%s ex02 starter groups / sum of patients" % mode, (len(starter), sum(v[1] for v in starter.values())),
              (37, 8756) if mode == "normal" else (37, 8755))
        canon = Counter()
        for (code, _), v in starter.items():
            if code in ("HX-BLK", "HX-CBD", "HX-PAR"):
                canon[code] += v[0]
        check("%s ex02 starter canonical visits BLK/CBD/PAR" % mode, (canon["HX-BLK"], canon["HX-CBD"], canon["HX-PAR"]),
              (2166, 6474, 2167) if mode == "normal" else (2165, 6474, 2167))
        if mode == "normal":
            raw = [r for r in bill if r["facility_code"] in ("HX-BLK", "HX-CBD", "HX-PAR")]
            n1 = agg(raw, lambda r: (r["facility_code"], r["payer"]))
            check("ex02 n1 visits / net / sum of patients", (len(raw), sum(r["net_fee"] for r in raw),
                                                             sum(v[1] for v in n1.values())), (10807, D("1273280.00"), 8519))
            n2 = agg(bill, lambda r: (r["facility_code"].upper(), r["payer"]))
            check("ex02 n2 keys / sum of patients", (len(n2), sum(v[1] for v in n2.values())), (24, 8708))
            n1a = sum(1 for r in bill if r["discount"] is not None)
            cbd_med = sum(1 for r in bill if r["discount"] is not None and (r["facility_key"], r["payer"]) == ("HX-CBD", "MEDICARE"))
            check("3a count(discount) sum / HX-CBD MEDICARE", (n1a, cbd_med), (10040, 2389))
            g = groups[("HX-CBD", "MEDICARE")]
            check("3d HX-CBD MEDICARE avg (sum/n vs sum/visits)", ("%.2f" % (g[5] / g[6]), "%.2f" % (g[5] / g[0])),
                  ("31.09", "30.81"))


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("ch11", "ch12", "ch13"):
        sys.stderr.write("usage: s02_hand_calcs.py ch11|ch12|ch13\n")
        sys.exit(2)
    globals()[sys.argv[1]]()
    bad = RESULTS.count(False)
    print("HAND CALCS %s: %d of %d match the chapter" % ("OK" if not bad else "DIFFER", len(RESULTS) - bad, len(RESULTS)))
    sys.exit(1 if bad else 0)
