"""Chapters 17-18 hand calculations: plain Python and decimal.Decimal, no Spark.

Re-derives the specification's expected values from the generated files by the
chapters' own rules (derivation A of the fixtures-and-derivations document) and
compares each with the value the chapter (or that document) states. Independent
of Spark: it confirms the fixtures and the arithmetic, not Spark's behaviour.
    python tools/s04_hand_calcs.py ch17|ch18
Exit 0 when every value matches, 1 otherwise (report-before-change: a mismatch
is reported, never "fixed" by changing an expected value).
"""
import json
import os
import sys
from collections import Counter, defaultdict
from decimal import Decimal as D

D17 = os.path.join("data", "healix", "ch17")
FILES17 = {"normal": "visit-documents.jsonl", "mutation": "visit-documents-mutation.jsonl",
           "empty": "visit-documents-empty.jsonl"}
CENT = D("0.01")
RESULTS = []


def check(label, got, want):
    ok = got == want
    RESULTS.append(ok)
    print("%s %s: %s%s" % ("MATCH" if ok else "DIFFERS", label, got, "" if ok else " (chapter: %s)" % (want,)))


def docs17(mode):
    with open(os.path.join(D17, FILES17[mode]), encoding="utf-8") as fh:
        return [json.loads(line, parse_float=D) for line in fh]


def reason17(doc, rule1="isnull", rule2="isnull"):
    """The ordered when of split_quarantine, with SQL three-valued logic (None = unknown)."""
    items = doc.get("items")
    size = None if items is None else len(items)
    r1 = (items is None) if rule1 == "isnull" else (None if size is None else size == 0)
    if r1:
        return "missing_items"
    if items is not None and rule2 == "isnull" and any(x.get("unit_fee") is None for x in items):
        return "item_missing_fee"  # rule2 "never": x.unit_fee == None is null for every element
    if doc.get("status") == "completed" and size == 0:
        return "completed_without_items"
    if doc.get("status") == "cancelled" and size is not None and size > 0:
        return "cancelled_with_items"
    return None


def split17(docs, **kw):
    kept, q = [], {}
    for d in docs:
        r = reason17(d, **kw)
        if r is None:
            kept.append(d)
        else:
            q[d["visit_id"]] = r
    return kept, q


def visits17(kept):
    return [{"visit_id": d["visit_id"], "facility_code": d["facility_code"], "visit_date": d["visit_date"],
             "status": d["status"], "patient_id": (d.get("patient") or {}).get("patient_id"),
             "postcode": (d.get("patient") or {}).get("postcode"),
             "item_count": None if d.get("items") is None else len(d["items"])} for d in kept]


def lines17(docs, outer=False):
    out = []
    for d in docs:
        items = d.get("items") or []
        if not items and outer:
            items = [None]
        for x in items:
            x = x or {}
            fee, qty = x.get("unit_fee"), x.get("qty")
            amt = None if fee is None or qty is None else (D(qty) * fee).quantize(CENT)
            out.append({"visit_id": d["visit_id"], "facility_code": d["facility_code"], "visit_date": d["visit_date"],
                        "line_no": x.get("line_no"), "service_code": x.get("service_code"), "qty": qty,
                        "unit_fee": fee, "line_amount": amt})
    return out


def ssum(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) if vals else None


def daily17(vis, lin, how="two_grain"):
    """key -> (visits, cancelled, lines, billed) under each way of building the report."""
    t = {}
    keys = sorted({(v["facility_code"], v["visit_date"]) for v in vis} |
                  ({(l["facility_code"], l["visit_date"]) for l in lin} if how == "from_lines" else set()))
    by_v = defaultdict(list)
    for l in lin:
        by_v[l["visit_id"]].append(l)
    status = {v["visit_id"]: v["status"] for v in vis}
    for k in keys:
        vk = [v for v in vis if (v["facility_code"], v["visit_date"]) == k]
        lk = [l for l in lin if (l["facility_code"], l["visit_date"]) == k]
        if how == "two_grain":
            b = ssum(l["line_amount"] for l in lk)
            t[k] = (len(vk), sum(v["status"] == "cancelled" for v in vk), ssum(v["item_count"] for v in vk),
                    b if b is not None else D("0.00"))
        elif how == "join_first":  # n7: visits left join lines, then count(*), count(when), sum, sum
            rows = [(v, l) for v in vk for l in (by_v[v["visit_id"]] or [None])]
            t[k] = (len(rows), sum(v["status"] == "cancelled" for v, _ in rows), ssum(v["item_count"] for v, _ in rows),
                    ssum(l["line_amount"] for _, l in rows if l) or D("0.00"))
        elif how == "from_lines":  # ex02 starter: lines inner join status
            ek = [l for l in lk if l["visit_id"] in status]
            if not ek:
                continue
            t[k] = (len({l["visit_id"] for l in ek}),
                    len({l["visit_id"] for l in ek if status[l["visit_id"]] == "cancelled"}), len(ek),
                    ssum(l["line_amount"] for l in ek))
        elif how in ("from_visits_star", "from_visits_line_no"):  # ex02 n2 / n3: visits left join lines
            rows = [(v, l) for v in vk for l in (by_v[v["visit_id"]] or [None])]
            n = len(rows) if how == "from_visits_star" else sum(1 for _, l in rows if l and l["line_no"] is not None)
            t[k] = (len(vk), sum(v["status"] == "cancelled" for v in vk), n,
                    ssum(l["line_amount"] for _, l in rows if l) or D("0.00"))
    return t


def totals(t):
    return tuple(sum(v[i] for v in t.values()) for i in range(4))


def first_w2(t, ref):
    names = ("visits", "cancelled", "lines", "billed")
    for k in sorted(ref):
        if k not in t:
            return "%s %s missing" % k
        for i, n in enumerate(names):
            if t[k][i] != ref[k][i]:
                return "%s %s %s=%s expected %s" % (k[0], k[1], n, t[k][i], ref[k][i])
    return None


def ch17():
    docs = docs17("normal")
    check("ch17 normal documents", len(docs), 1508)
    kept, q = split17(docs)
    check("ch17 kept / quarantined", (len(kept), len(q)), (1502, 6))
    check("ch17 quarantine reasons", q, {"V17-9001": "missing_items", "V17-9002": "missing_items",
                                         "V17-9005": "item_missing_fee", "V17-9006": "item_missing_fee",
                                         "V17-9003": "completed_without_items", "V17-9004": "cancelled_with_items"})
    vis, lin = visits17(kept), lines17(kept)
    canc = sorted(v["visit_id"] for v in vis if v["status"] == "cancelled")
    zero = sorted(v["visit_id"] for v in vis if v["item_count"] == 0)
    check("ch17 cancelled = empty lists / unknown lists", (len(canc), canc == zero,
                                                          sum(v["item_count"] is None for v in vis)), (75, True, 0))
    check("ch17 lines / billed", (len(lin), ssum(l["line_amount"] for l in lin)), (3678, D("244984.80")))
    per_clinic = {}
    for f in ("HX-BLK", "HX-CBD", "HX-PAR"):
        per_clinic[f] = (sum(v["facility_code"] == f for v in vis),
                         sum(v["facility_code"] == f and v["status"] == "cancelled" for v in vis),
                         sum(l["facility_code"] == f for l in lin))
    check("ch17 per clinic visits / cancelled / lines", per_clinic,
          {"HX-BLK": (501, 25, 1226), "HX-CBD": (501, 25, 1227), "HX-PAR": (500, 25, 1225)})
    t = daily17(vis, lin)
    want = [("HX-BLK", "2026-05-04", 72, 3, 177, "11056.55"), ("HX-BLK", "2026-05-05", 71, 4, 174, "11146.05"),
            ("HX-BLK", "2026-05-06", 71, 4, 172, "11376.20"), ("HX-BLK", "2026-05-07", 72, 3, 177, "11385.25"),
            ("HX-BLK", "2026-05-08", 71, 4, 173, "10950.30"), ("HX-BLK", "2026-05-09", 71, 4, 175, "11477.90"),
            ("HX-BLK", "2026-05-10", 73, 3, 178, "11618.25"), ("HX-CBD", "2026-05-04", 73, 3, 179, "11892.90"),
            ("HX-CBD", "2026-05-05", 72, 3, 177, "11166.80"), ("HX-CBD", "2026-05-06", 71, 4, 175, "11151.95"),
            ("HX-CBD", "2026-05-07", 71, 4, 173, "11342.10"), ("HX-CBD", "2026-05-08", 72, 3, 177, "11348.00"),
            ("HX-CBD", "2026-05-09", 71, 4, 174, "10944.80"), ("HX-CBD", "2026-05-10", 71, 4, 172, "11265.25"),
            ("HX-PAR", "2026-05-04", 71, 4, 173, "12313.40"), ("HX-PAR", "2026-05-05", 72, 4, 176, "12794.95"),
            ("HX-PAR", "2026-05-06", 72, 3, 177, "12477.65"), ("HX-PAR", "2026-05-07", 71, 4, 172, "12003.95"),
            ("HX-PAR", "2026-05-08", 71, 4, 174, "12481.25"), ("HX-PAR", "2026-05-09", 72, 3, 177, "12560.00"),
            ("HX-PAR", "2026-05-10", 71, 3, 176, "12231.30")]
    check("ch17 daily table (21 rows)", t, {(f, d): (a, b, c, D(m)) for f, d, a, b, c, m in want})
    check("ch17 daily totals", totals(t), (1502, 75, 3678, D("244984.80")))
    by_l = defaultdict(list)
    for l in lin:
        by_l[l["visit_id"]].append((l["line_no"], l["service_code"], l["qty"], l["line_amount"]))
    by_v = {v["visit_id"]: v for v in vis}
    named = {"V17-0001": ("HX-BLK", "2026-05-04", "completed", "P17-0008", "2148", 4,
                          [(1, "ECG", 1, "48.25"), (2, "DRESS", 1, "31.75"), (3, "VACC", 1, "22.40"),
                           (4, "CONS-STD", 1, "85.50")]),
             "V17-0006": ("HX-PAR", "2026-05-09", "completed", "P17-0043", "2150", 3,
                          [(1, "ECG", 1, "48.25"), (2, "DRESS", 2, "63.50"), (3, "VACC", 1, "22.40")]),
             "V17-0020": ("HX-CBD", "2026-05-09", "cancelled", "P17-0141", "2000", 0, []),
             "V17-0025": ("HX-BLK", "2026-05-07", "completed", "P17-0176", "2148", 4,
                          [(1, "CONS-LONG", 1, "142.00"), (2, "ECG", 1, "48.25"), (3, "DRESS", 1, "31.75"),
                           (4, "VACC", 1, "22.40")]),
             "V17-0778": ("HX-BLK", "2026-05-04", "completed", "P17-0047", "2148", 3,
                          [(1, "VACC", 1, "22.40"), (2, "CONS-STD", 1, "85.50"), (3, "CONS-LONG", 1, "142.00")]),
             "V17-9007": ("HX-CBD", "2026-05-04", "completed", "P17-0907", "2000", 2,
                          [(1, "CONS-LONG", 1, "142.00"), (2, "VACC", 2, "44.80")]),
             "V17-9008": ("HX-BLK", "2026-05-10", "completed", "P17-0908", "2148", 1, [(1, "CONS-STD", 1, "85.50")])}
    got = {k: tuple(by_v[k][c] for c in ("facility_code", "visit_date", "status", "patient_id", "postcode",
                                         "item_count")) + (by_l[k],) for k in named}
    check("ch17 seven named visits", got, {k: v[:6] + ([(a, b, c, D(m)) for a, b, c, m in v[6]],)
                                           for k, v in named.items()})
    svc = Counter(l["service_code"] for l in lin)
    bill = defaultdict(D)
    for l in lin:
        bill[l["service_code"]] += l["line_amount"]
    check("ch17 lines per service", dict(svc), {"CONS-LONG": 676, "CONS-STD": 751, "DRESS": 750, "ECG": 750,
                                                 "VACC": 751})
    check("ch17 billed per service", dict(bill), {"CONS-LONG": D("95992.00"), "CONS-STD": D("64210.50"),
                                                   "DRESS": D("31750.00"), "ECG": D("36187.50"),
                                                   "VACC": D("16844.80")})
    check("ch17 item_count distribution", dict(Counter(v["item_count"] for v in vis)),
          {0: 75, 1: 301, 2: 376, 3: 375, 4: 375})
    check("ch17 qty 2 lines", sum(l["qty"] == 2 for l in lin), 251)
    check("ch17 duplicate line keys (normal)", [k for k, n in Counter((l["visit_id"], l["line_no"]) for l in lin).items()
                                                if n > 1], [])

    mk, mq = split17(docs17("mutation"))
    mv, ml = visits17(mk), lines17(mk)
    mt = daily17(mv, ml)
    check("ch17 mutation kept / quarantined", (len(mk), len(mq)), (1502, 6))
    check("ch17 mutation duplicate line keys", [k for k, n in Counter((l["visit_id"], l["line_no"]) for l in ml).items()
                                                if n > 1], [("V17-0778", 2)])
    check("ch17 mutation V17-0778 item_count", {v["visit_id"]: v for v in mv}["V17-0778"]["item_count"], 4)
    check("ch17 mutation changed daily rows", {k: mt[k] for k in t if mt[k] != t[k]},
          {("HX-BLK", "2026-05-04"): (72, 3, 178, D("11142.05"))})
    check("ch17 mutation totals", totals(mt), (1502, 75, 3679, D("245070.30")))
    check("ch17 mutation CONS-STD lines / billed", (Counter(l["service_code"] for l in ml)["CONS-STD"],
                                                    ssum(l["line_amount"] for l in ml if l["service_code"] == "CONS-STD")),
          (752, D("64296.00")))
    check("ch17 empty documents", len(docs17("empty")), 0)

    def variant(label, want, rule1="isnull", rule2="isnull", outer=False, raw_lines=False, how="two_grain",
                source=None):
        k, qq = split17(docs, rule1=rule1, rule2=rule2)
        v = visits17(k)
        l = lines17(docs if raw_lines else k, outer=outer)
        tt = daily17(v, l, how=how)
        changed = sum(tt.get(x) != t[x] for x in t)
        check("ch17 %s (kept, quarantined, lines, daily totals, billed, rows changed, first W2)" % label,
              (len(k), len(qq), len(l), totals(tt)[:3], ssum(x["line_amount"] for x in l), changed, first_w2(tt, t)),
              want)

    b = D("244984.80")
    variant("3b / ex01 n1 explode_outer", (1502, 6, 3753, (1502, 75, 3678), b, 0, None), outer=True)
    variant("3d / ex01 n2 rule 1 size == 0", (1429, 79, 3678, (1429, 0, 3678), b, 21,
                                              "HX-BLK 2026-05-04 visits=69 expected 72"), rule1="size0")
    variant("ex01 n4 lines before the quarantine", (1502, 6, 3682, (1502, 75, 3678), D("245155.80"), 2,
                                                    "HX-CBD 2026-05-09 billed=11030.30 expected 10944.80"),
            raw_lines=True)
    variant("ex01 n5 == None in exists", (1504, 4, 3681, (1504, 75, 3681), D("245070.30"), 2,
                                          "HX-BLK 2026-05-10 visits=74 expected 73"), rule2="never")
    variant("ex01 n7 join, then aggregate", (1502, 6, 3678, (3753, 75, 11180), b, 21,
                                             "HX-BLK 2026-05-04 visits=180 expected 72"), how="join_first")
    variant("ex02 starter report from lines", (1502, 6, 3678, (1427, 0, 3678), b, 21,
                                               "HX-BLK 2026-05-04 visits=69 expected 72"), how="from_lines")
    variant("ex02 n2 visits left join lines, count(*)", (1502, 6, 3678, (1502, 75, 3753), b, 21,
                                                         "HX-BLK 2026-05-04 lines=180 expected 177"),
            how="from_visits_star")
    variant("ex02 n3 visits left join lines, count(line_no)", (1502, 6, 3678, (1502, 75, 3678), b, 0, None),
            how="from_visits_line_no")
    variant("ex02 n4 explode_outer + starter", (1502, 6, 3753, (1502, 75, 3753), b, 21,
                                                "HX-BLK 2026-05-04 lines=180 expected 177"), outer=True,
            how="from_lines")
    check("ch17 3e kept visits with a CONS-LONG line / most CONS-LONG lines in one visit",
          (sum(any(x["service_code"] == "CONS-LONG" for x in d["items"]) for d in kept),
           max(sum(x["service_code"] == "CONS-LONG" for x in d["items"]) for d in kept)), (676, 1))
    check("ch17 3f visits join lines (inner) rows", sum(len([l for l in lin if l["visit_id"] == v["visit_id"]])
                                                        for v in vis), 3678)
    with open(os.path.join(D17, FILES17["normal"]), encoding="utf-8") as fh:
        absent = [json.loads(x)["visit_id"] for x in fh if '"items":' not in x]
    check("ch17 3g null-or-absent / absent only", (sorted(d["visit_id"] for d in docs if d.get("items") is None),
                                                   absent), (["V17-9001", "V17-9002"], ["V17-9002"]))


def reason18(d, eqnull=False):
    it = d.get("items")
    if it is None:
        return "missing_items"
    if not eqnull and any(x.get("unit_fee") is None for x in it):
        return "item_missing_fee"
    if d["status"] == "completed" and len(it) == 0:
        return "completed_without_items"
    if d["status"] == "cancelled" and len(it) > 0:
        return "cancelled_with_items"
    return None


def report18(docs, first="2026-05-04", last="2026-05-10", coalesce_q=True, inner_q=False, eqnull=False,
             vday_from_docs=False, cancelled_star=False, last_exclusive=False, vday_from_lines=False):
    """Derivation (A): the DataFrame side's rules (fixtures document section 3, function A), plus n4."""
    rs = {d["visit_id"]: reason18(d, eqnull) for d in docs}
    kept = [d for d in docs if rs[d["visit_id"]] is None]
    v = {}
    for d in (docs if vday_from_docs else kept):
        rows = [None] if not vday_from_lines else (d.get("items") or [])  # n4: one row per exploded line
        for _ in rows:
            r = v.setdefault((d["facility_code"], d["visit_date"]), [0, 0, None])
            r[0] += 1
            r[1] += 1 if (cancelled_star or d["status"] == "cancelled") else 0
            it = d.get("items")
            if it is not None:
                r[2] = (r[2] or 0) + len(it)
    lsum = {}
    for d in kept:
        for x in d.get("items") or []:
            if x.get("unit_fee") is None:
                continue
            k = (d["facility_code"], d["visit_date"])
            lsum[k] = lsum.get(k, D("0.00")) + (x["qty"] * x["unit_fee"]).quantize(CENT)
    q = Counter((d["facility_code"], d["visit_date"]) for d in docs if rs[d["visit_id"]] is not None)
    out = []
    for k in sorted(v):
        if not (first <= k[1] and (k[1] < last if last_exclusive else k[1] <= last)):
            continue
        if inner_q and k not in q:
            continue
        out.append((k[0], k[1], v[k][0], v[k][1], v[k][2], lsum.get(k, D("0.00")), q.get(k, 0 if coalesce_q else None)))
    return out


def sqlite18(path, first="2026-05-04", last="2026-05-10"):
    """Derivation (B): REPORT_SQL translated line for line to SQLite JSON1, money in integer cents."""
    import sqlite3
    c = sqlite3.connect(":memory:")
    c.execute("create table documents(doc text)")
    with open(path, encoding="utf-8") as fh:
        c.executemany("insert into documents values(?)", [(x,) for x in fh])
    sql = """
    with docs as (
      select doc, json_extract(doc,'$.facility_code') facility_code, json_extract(doc,'$.visit_date') visit_date,
             json_extract(doc,'$.status') status,
             case when json_type(doc,'$.items') is null or json_type(doc,'$.items')='null' then 'missing_items'
                  when exists(select 1 from json_each(doc,'$.items') e where json_type(e.value,'$.unit_fee') is null
                              or json_type(e.value,'$.unit_fee')='null') then 'item_missing_fee'
                  when json_extract(doc,'$.status')='completed' and json_array_length(doc,'$.items')=0
                       then 'completed_without_items'
                  when json_extract(doc,'$.status')='cancelled' and json_array_length(doc,'$.items')>0
                       then 'cancelled_with_items'
             end reason from documents),
    kept as (select * from docs where reason is null),
    v_day as (select facility_code, visit_date, count(*) visits, sum(status='cancelled') cancelled,
                     sum(json_array_length(doc,'$.items')) lines from kept group by 1,2),
    l_day as (select k.facility_code, k.visit_date,
                     sum(cast(round(json_extract(e.value,'$.qty')*json_extract(e.value,'$.unit_fee')*100) as integer)) cents
              from kept k, json_each(k.doc,'$.items') e group by 1,2),
    q_day as (select facility_code, visit_date, count(*) quarantined from docs where reason is not null group by 1,2)
    select v.facility_code, v.visit_date, v.visits, v.cancelled, v.lines, coalesce(l.cents,0), coalesce(q.quarantined,0)
    from v_day v left join l_day l using(facility_code, visit_date) left join q_day q using(facility_code, visit_date)
    where v.visit_date between ? and ? order by 1,2"""
    return [(a, b, c_, d, e, (D(f) / 100).quantize(CENT), g) for a, b, c_, d, e, f, g in c.execute(sql, (first, last))]


def mdiff(a, b):
    ca, cb = Counter(a), Counter(b)
    return sum((ca - cb).values()), sum((cb - ca).values())


def tot18(r):
    return (len(r), sum(x[2] for x in r), sum(x[3] for x in r), sum((x[4] or 0) for x in r),
            sum((x[5] for x in r), D("0.00")), sum((x[6] or 0) for x in r))


def ch18():
    want = [("HX-BLK", "2026-05-04", 72, 3, 177, "11056.55", 0), ("HX-BLK", "2026-05-05", 71, 4, 174, "11146.05", 0),
            ("HX-BLK", "2026-05-06", 71, 4, 172, "11376.20", 0), ("HX-BLK", "2026-05-07", 72, 3, 177, "11385.25", 0),
            ("HX-BLK", "2026-05-08", 71, 4, 173, "10950.30", 1), ("HX-BLK", "2026-05-09", 71, 4, 175, "11477.90", 0),
            ("HX-BLK", "2026-05-10", 73, 3, 178, "11618.25", 1), ("HX-CBD", "2026-05-04", 73, 3, 179, "11892.90", 0),
            ("HX-CBD", "2026-05-05", 72, 3, 177, "11166.80", 0), ("HX-CBD", "2026-05-06", 71, 4, 175, "11151.95", 1),
            ("HX-CBD", "2026-05-07", 71, 4, 173, "11342.10", 0), ("HX-CBD", "2026-05-08", 72, 3, 177, "11348.00", 0),
            ("HX-CBD", "2026-05-09", 71, 4, 174, "10944.80", 1), ("HX-CBD", "2026-05-10", 71, 4, 172, "11265.25", 0),
            ("HX-PAR", "2026-05-04", 71, 4, 173, "12313.40", 0), ("HX-PAR", "2026-05-05", 72, 4, 176, "12794.95", 1),
            ("HX-PAR", "2026-05-06", 72, 3, 177, "12477.65", 0), ("HX-PAR", "2026-05-07", 71, 4, 172, "12003.95", 1),
            ("HX-PAR", "2026-05-08", 71, 4, 174, "12481.25", 0), ("HX-PAR", "2026-05-09", 72, 3, 177, "12560.00", 0),
            ("HX-PAR", "2026-05-10", 71, 3, 176, "12231.30", 0)]
    table = [(f, d, v, c, n, D(b), q) for f, d, v, c, n, b, q in want]
    docs = docs17("normal")
    n = report18(docs)
    check("ch18 normal report (A) = Section 18.3 table", n, table)
    check("ch18 normal report (B, SQLite) = (A)", sqlite18(os.path.join(D17, FILES17["normal"])), n)
    check("ch18 normal totals (rows, visits, cancelled, lines, billed, quarantined)", tot18(n),
          (21, 1502, 75, 3678, D("244984.80"), 6))
    check("ch18 visits + quarantined = documents", tot18(n)[1] + tot18(n)[5], len(docs))
    reasons = {d["visit_id"]: reason18(d) for d in docs}
    check("ch18 quarantine clinic-days", sorted((d["facility_code"], d["visit_date"], d["visit_id"]) for d in docs
                                                if reasons[d["visit_id"]]),
          [("HX-BLK", "2026-05-08", "V17-9003"), ("HX-BLK", "2026-05-10", "V17-9006"),
           ("HX-CBD", "2026-05-06", "V17-9001"), ("HX-CBD", "2026-05-09", "V17-9004"),
           ("HX-PAR", "2026-05-05", "V17-9005"), ("HX-PAR", "2026-05-07", "V17-9002")])
    m = report18(docs17("mutation"))
    check("ch18 mutation (B) = (A)", sqlite18(os.path.join(D17, FILES17["mutation"])), m)
    check("ch18 mutation changed rows", [(x, y) for x, y in zip(n, m) if x != y],
          [(table[0], ("HX-BLK", "2026-05-04", 72, 3, 178, D("11142.05"), 0))])
    check("ch18 mutation totals", tot18(m), (21, 1502, 75, 3679, D("245070.30"), 6))
    check("ch18 empty (A, B)", (report18([]), sqlite18(os.path.join(D17, FILES17["empty"]))), ([], []))

    def var(label, s, want_rows, want_diff, first_missing=None, first_extra=None, totals=None, sql_side=True):
        d = mdiff(n, s) if sql_side else mdiff(s, n)
        fm = [x for x in (n if sql_side else s) if x not in (s if sql_side else n)][:1]
        fe = [x for x in (s if sql_side else n) if x not in (n if sql_side else s)][:1]
        got = (len(s), d) + ((fm[0] if fm else None,) if first_missing is not None else ()) + \
              ((fe[0] if fe else None,) if first_extra is not None else ()) + ((tot18(s),) if totals else ())
        exp = (want_rows, want_diff) + ((first_missing,) if first_missing is not None else ()) + \
              ((first_extra,) if first_extra is not None else ()) + ((totals,) if totals else ())
        check("ch18 %s (rows, (missing, extra)%s)" % (label, ", first missing / extra" if first_missing else ""),
              got, exp)

    r0 = table[0]
    var("3a no coalesce on quarantined (SQL)", report18(docs, coalesce_q=False), 21, (15, 15), r0, r0[:6] + (None,))
    s3a = report18(docs, coalesce_q=False)
    check("ch18 3b self-join == / eqNullSafe / exceptAll(s, s)",
          (sum(1 for x in s3a if None not in x), len(s3a), mdiff(s3a, s3a)[0]), (6, 21, 0))
    dbl = n + n
    check("ch18 3c subtract both ways / exceptAll both ways",
          ((len(set(n) - set(dbl)), len(set(dbl) - set(n))), mdiff(n, dbl)), ((0, 0), (0, 21)))
    differ = [(x[0], x[1], repr(float(x[5]) / 1000.0)) for x in n
              if float(x[5]) / 1000.0 != float((x[5] / D(1000)).quantize(D("1e-8")))]
    check("ch18 3d double quotients that differ from the decimal(26,8) ones (count, HX-BLK 05-05)",
          (len(differ), [r for r in differ if r[:2] == ("HX-BLK", "2026-05-05")]),
          (7, [("HX-BLK", "2026-05-05", "11.146049999999999")]))
    var("3e LAST = 2026-05-06 (both sides; vs the 21-row table)", report18(docs, last="2026-05-06"), 9, (12, 0),
        totals=(9, 645, 32, 1580, D("105376.45"), 2))
    var("3f / x.unit_fee = NULL (SQL)", report18(docs, eqnull=True), 21, (2, 2),
        ("HX-BLK", "2026-05-10", 73, 3, 178, D("11618.25"), 1), ("HX-BLK", "2026-05-10", 74, 3, 179, D("11618.25"), 0))
    check("ch18 3f HX-PAR 2026-05-05 on the SQL side", [x for x in report18(docs, eqnull=True)
                                                         if x[:2] == ("HX-PAR", "2026-05-05")],
          [("HX-PAR", "2026-05-05", 73, 4, 178, D("12880.45"), 0)])
    var("ex01 n1 reason = NULL (SQL keeps nothing)", [], 0, (21, 0))
    var("ex01 n2 inner join q_day (SQL)", report18(docs, inner_q=True), 6, (15, 0))
    s4 = report18(docs, vday_from_lines=True)
    var("ex01 n4 v_day after explode (SQL; cancelled 0 on every row)", s4, 21, (21, 21))
    check("ch18 ex01 n4 cancelled on the SQL side", sum(x[3] for x in s4), 0)
    var("ex01 n5 count(status = 'cancelled') (SQL)", report18(docs, cancelled_star=True), 21, (21, 21), r0,
        ("HX-BLK", "2026-05-04", 72, 72, 177, D("11056.55"), 0))
    s6 = report18(docs, coalesce_q=False)
    check("ch18 ex01 n6 both sides without coalesce: (missing, extra), first null key, R1 (nulls as 0)",
          (mdiff(s6, s6), [x[:2] for x in s6 if x[6] is None][:1], tot18(s6)[1] + tot18(s6)[5]),
          ((0, 0), [("HX-BLK", "2026-05-04")], 1508))
    var("ex01 n7 v_day from docs (SQL)", report18(docs, vday_from_docs=True), 21, (6, 6))
    var("ex01 n8 DataFrame side last exclusive (missing = DF not in SQL)", report18(docs, last_exclusive=True), 18,
        (0, 3), totals=(18, 1287, 65, 3152, D("209870.00"), 5), sql_side=False)
    sw = [(x[0], x[1], x[2], x[4], x[3], x[5], x[6]) for x in n]
    check("ch18 ex02 starter (lines before cancelled): (missing, extra), first extra, rows with lines = cancelled",
          (mdiff(n, sw), sw[0], sum(1 for x in n if x[3] == x[4])),
          ((21, 21), ("HX-BLK", "2026-05-04", 72, 177, 3, D("11056.55"), 0), 0))


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in CHAPTERS:
        sys.stderr.write("usage: s04_hand_calcs.py %s\n" % "|".join(CHAPTERS))
        return 2
    globals()[sys.argv[1]]()
    print("HAND CALCS %s: %d of %d match the chapter" % ("OK" if all(RESULTS) else "DIFFER", sum(RESULTS), len(RESULTS)))
    return 0 if all(RESULTS) else 1


CHAPTERS = ("ch17", "ch18")

if __name__ == "__main__":
    sys.exit(main())
