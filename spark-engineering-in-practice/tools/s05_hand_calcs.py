"""Session S05 hand calculations: plain Python (and SQLite), no Spark.

Re-derives the specification's expected values from the generated files by the
chapters' own rules (derivations A and B of the fixtures-and-derivations documents)
and compares each with the value the chapter (or that document) states. Independent
of Spark: it confirms the fixtures and the arithmetic, not Spark's behaviour.
    python tools/s05_hand_calcs.py <ch19 | ch20 | ch21 | ch22>
Exit 0 when every value matches, 1 otherwise (report-before-change: a mismatch
is reported, never "fixed" by changing an expected value).
"""
import calendar
import os
import re
import sqlite3
import sys
from collections import Counter
from datetime import datetime

RESULTS = []


def check(label, got, want):
    ok = got == want
    RESULTS.append(ok)
    print("%s %s: %s%s" % ("MATCH" if ok else "DIFFERS", label, got, "" if ok else " (chapter: %s)" % (want,)))


# Chapter 19 -------------------------------------------------------------------------------------
D19 = os.path.join("data", "healix", "ch19")
STAT19 = {"booked", "attended", "cancelled", "did_not_attend", "rescheduled"}
ORDER19 = ["malformed_row", "invalid_timestamp", "invalid_status", "missing_facility_code", "duplicate_exact",
           "test_facility"]


def ts_ok(s):
    return s is not None and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", s) is not None


def secs(s):
    return calendar.timegm(datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").timetuple())


def lines19(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read().split("\n")[1:-1]


def derive19(lines, swap24=False, drop_id=None, null_safe_test=False, colleague=None):
    """Derivation (A): the rules of Section 19.5.9 with three-valued logic at every filter.
    colleague: None (reference split), "starter" (bad / ~bad with facility_code == ""), "coalesce" (ex02 n2)."""
    recs = []
    for ln in lines:
        f = ln.split(",")
        malformed = len(f) != 8
        g = [None if x == "" else x for x in (f + [None] * 8)[:8]]
        rules = [("malformed_row", malformed), ("invalid_timestamp", not ts_ok(g[3])),
                 ("invalid_status", g[4] is None or g[4] not in STAT19),
                 ("missing_facility_code", g[2] is None or g[2].strip() == "")]
        if swap24:
            rules[1], rules[3] = rules[3], rules[1]
        reasons = [r for r, hit in rules if hit]
        if colleague:
            # bad = malformed | ts_bad | status_bad | (facility_code == ""): null for a null clinic otherwise false
            fac = None if g[2] is None else (g[2] == "")
            others = malformed or not ts_ok(g[3]) or g[4] is None or g[4] not in STAT19
            bad = True if others else fac  # True, False or None (unknown)
            if bad is True:
                reasons = [next(r for r, hit in rules[:3] if hit)] if others else ["missing_facility_code"]
            elif bad is None and colleague == "starter":
                reasons = None  # in neither rejected nor passing
            else:
                reasons = []
        recs.append({"line": ln, "f": g, "reasons": reasons, "n": len(f)})
    rejected = [r for r in recs if r["reasons"]]
    if drop_id:
        rejected = [r for r in rejected if r["f"][0] != drop_id]
    passing = [r for r in recs if r["reasons"] == []]
    seen, firsts, dups = set(), [], []
    for r in passing:
        key = tuple(r["f"])
        (dups if key in seen else firsts).append(r)
        seen.add(key)
    if null_safe_test:
        test = [r for r in firsts if r["f"][2] == "HX-TEST"]
        included = [r for r in firsts if r["f"][2] is None or r["f"][2] != "HX-TEST"]
    else:  # != "HX-TEST" is unknown for a null clinic: the row is in neither filter
        test = [r for r in firsts if r["f"][2] == "HX-TEST"]
        included = [r for r in firsts if r["f"][2] is not None and r["f"][2] != "HX-TEST"]
    c = Counter(r["reasons"][0] for r in rejected)
    c["duplicate_exact"], c["test_facility"] = len(dups), len(test)
    profile = Counter((r["f"][2], r["f"][4]) for r in included)
    return {"counts": tuple(c[k] for k in ORDER19), "included": len(included), "excluded": len(dups) + len(test),
            "rejected": len(rejected), "profile": profile, "cells": len(profile),
            "start_sum": sum(secs(r["f"][3]) for r in included if ts_ok(r["f"][3])),
            "recs": recs, "included_rows": included, "null_clinic_included": sum(r["f"][2] is None for r in included)}


def sqlite19(path):
    """Derivation (B): SQLite over the raw lines; the fields split in Python, the rules as one ordered CASE."""
    db = sqlite3.connect(":memory:")
    db.execute("create table raw(n integer, line text, nf integer, f1, f2, f3, f4, f5, f6, f7, f8)")
    for i, ln in enumerate(lines19(path)):
        f = ln.split(",")
        g = [None if x == "" else x for x in (f + [None] * 8)[:8]]
        db.execute("insert into raw values (?,?,?,?,?,?,?,?,?,?,?)", [i, ln, len(f)] + g)
    db.execute("""create table cls as select *, case
        when nf != 8 then 'malformed_row'
        when f4 is null or f4 not glob '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]Z'
             then 'invalid_timestamp'
        when f5 is null or f5 not in ('booked','attended','cancelled','did_not_attend','rescheduled')
             then 'invalid_status'
        when f3 is null or trim(f3) = '' then 'missing_facility_code' end as reason from raw""")
    db.execute("""create table pas as select *, row_number() over (partition by line order by n) as k
                  from cls where reason is null""")
    rej = dict(db.execute("select reason, count(*) from cls where reason is not null group by reason").fetchall())
    dup = db.execute("select count(*) from pas where k > 1").fetchone()[0]
    test = db.execute("select count(*) from pas where k = 1 and f3 = 'HX-TEST'").fetchone()[0]
    inc = "from pas where k = 1 and f3 != 'HX-TEST'"
    n_inc = db.execute("select count(*) " + inc).fetchone()[0]
    prof = Counter({(a, b): c for a, b, c in db.execute("select f3, f5, count(*) %s group by f3, f5" % inc)})
    ssum = db.execute("select sum(cast(strftime('%%s', replace(replace(f4,'T',' '),'Z','')) as integer)) %s"
                      % inc).fetchone()[0]
    counts = tuple(rej.get(k, 0) for k in ORDER19[:4]) + (dup, test)
    return {"counts": counts, "included": n_inc, "profile": prof, "start_sum": ssum}


def ch19():
    normal, mutation = os.path.join(D19, "appointments.csv"), os.path.join(D19, "appointments-mutation.csv")
    want_prof = {"HX-BLK": (135, 48, 46, 46, 45), "HX-CBD": (139, 46, 44, 47, 44), "HX-PAR": (136, 44, 48, 45, 47)}
    stat = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
    flat = {(c, s): v for c, vs in want_prof.items() for s, v in zip(stat, vs)}
    for name, fn in (("A", lambda p: derive19(lines19(p))), ("B", sqlite19)):
        a = fn(normal)
        check("ch19 %s normal reason counts" % name, a["counts"], (5, 8, 6, 10, 7, 4))
        check("ch19 %s normal included" % name, a["included"], 960)
        check("ch19 %s normal profile (15 cells)" % name, dict(a["profile"]), flat)
        check("ch19 %s normal unix_seconds sum" % name, a["start_sum"], 1701653163300)
        m = fn(mutation)
        check("ch19 %s mutation reason counts" % name, m["counts"], (5, 107, 6, 9, 7, 3))
        check("ch19 %s mutation included" % name, m["included"], 863)
    a = derive19(lines19(normal))
    check("ch19 A normal 1000 = 960 + 11 + 29", (len(a["recs"]), a["included"], a["excluded"], a["rejected"]),
          (1000, 960, 11, 29))
    check("ch19 A per clinic 320", sorted(Counter(r["f"][2] for r in a["included_rows"]).values()), [320, 320, 320])
    by_id = {}
    for r in a["recs"]:
        by_id.setdefault(r["f"][0], []).append(r)
    check("ch19 A A19-0811 reasons", by_id["A19-0811"][0]["reasons"], ["invalid_timestamp", "missing_facility_code"])
    check("ch19 A A19-0050 raw_record", by_id["A19-0050"][0]["line"],
          "A19-0050,P19-0351,,2026-03-03T05:30:00Z,booked,2026-03-05T14:00:00Z,CR19-0050,")
    a1 = next(r for r in a["included_rows"] if r["f"][0] == "A19-0001")
    check("ch19 A A19-0001 unix_seconds", (secs(a1["f"][3]), secs(a1["f"][5])), (1772414100, 1772719200))
    m = derive19(lines19(mutation))
    check("ch19 A mutation 127 rejected; gate 12700 > 5000", (m["rejected"], m["rejected"] * 100 > 5 * 1000),
          (127, True))
    check("ch19 A normal gate 2900 <= 5000", a["rejected"] * 100 <= 5 * 1000, True)
    # ex01 negatives ----------------------------------------------------------------------
    n1 = derive19(lines19(normal), drop_id="A19-0050")
    check("ch19 n1 rejected and R1", (n1["rejected"], 1000 - n1["included"] - n1["excluded"] - n1["rejected"]), (28, 1))
    n3 = derive19(lines19(normal), swap24=True)
    check("ch19 n3 invalid_timestamp / missing_facility_code", (n3["counts"][1], n3["counts"][3]), (7, 11))
    drift = [ln + ",web" for ln in lines19(normal)]
    n5 = derive19(drift)
    check("ch19 n5 malformed_row / included / cells", (n5["counts"][0], n5["included"], n5["cells"]), (995, 5, 4))
    check("ch19 n5 included rescheduled value", sorted({r["f"][7] for r in n5["included_rows"]}), ["web"])
    # ex02 ----------------------------------------------------------------------------------
    st = derive19(lines19(normal), colleague="starter")
    check("ch19 ex02 starter 960 + 11 + 19 (10 lost)",
          (st["included"], st["excluded"], st["rejected"], 1000 - st["included"] - st["excluded"] - st["rejected"]),
          (960, 11, 19, 10))
    stm = derive19(lines19(mutation), colleague="starter")
    check("ch19 ex02 starter mutation 863 + 10 + 118", (stm["included"], stm["excluded"], stm["rejected"]),
          (863, 10, 118))
    n2 = derive19(lines19(normal), colleague="coalesce")
    check("ch19 ex02 n2 960 + 11 + 19, 15 cells", (n2["included"], n2["excluded"], n2["rejected"], n2["cells"]),
          (960, 11, 19, 15))
    n4 = derive19(lines19(normal), colleague="coalesce", null_safe_test=True)
    check("ch19 ex02 n4 970 included, 10 null clinics, 20 cells", (n4["included"], n4["null_clinic_included"],
                                                                   n4["cells"]), (970, 10, 20))
    nulls = Counter(r["f"][4] for r in n4["included_rows"] if r["f"][2] is None)
    check("ch19 ex02 n4 null-clinic statuses", dict(nulls),
          {"attended": 4, "booked": 2, "rescheduled": 2, "cancelled": 1, "did_not_attend": 1})


# Chapter 20 -------------------------------------------------------------------------------------
D20 = os.path.join("data", "healix", "ch20")
B20 = ("2026-03-06", "2026-03-07", "2026-03-08")
OUT20 = ("inserted", "updated", "unchanged", "stale", "conflict")


def load20(name):
    with open(os.path.join(D20, name), encoding="utf-8") as fh:
        lines = fh.read().split("\n")
    assert lines[-1] == ""
    return [ln.split(",") for ln in lines[1:-1]]


def crc20(r):
    import zlib
    return zlib.crc32("|".join([r[0], r[1], r[2], str(secs(r[3])), r[4], r[5], str(secs(r[6]))]).encode("utf-8"))


def merge20(state, delta, rule="sequence"):
    """Derivation A: the rule of Section 20.5.4 (or 'arrival': the extract always wins; 'seqonly': n6)."""
    c = dict.fromkeys(OUT20, 0)
    new, ids = dict(state), []
    for r in delta:
        cur = state.get(r[0])
        if cur is None:
            k = "inserted"
        elif rule == "arrival":
            k = "unchanged" if cur == r else "updated"
        elif int(r[5]) > int(cur[5]):
            k = "updated"
        elif int(r[5]) < int(cur[5]):
            k = "stale"
        elif cur == r or rule == "seqonly":
            k = "unchanged"
        else:
            k = "conflict"
            ids.append(r[0])
        c[k] += 1
        if k in ("inserted", "updated"):
            new[r[0]] = r
    return new, c, ids


def tup(c):
    return tuple(c[o] for o in OUT20)


def sqlite20():
    """Derivation B: SQLite over the raw lines; crc32 borrowed from zlib."""
    import zlib
    db = sqlite3.connect(":memory:")
    db.create_function("crc32", 1, lambda s: zlib.crc32(s.encode("utf-8")))
    cols = "a, p, f, t, st, q, x"

    def load(t, name):
        db.execute("create table %s(line text, %s)" % (t, cols))
        for r in load20(name):
            db.execute("insert into %s values (?,?,?,?,?,?,?,?)" % t, [",".join(r)] + r[:5] + [int(r[5]), r[6]])

    def ck(t):
        return db.execute("select count(*), coalesce(sum(crc32(a||'|'||p||'|'||f||'|'||strftime('%%s', t)||'|'||st||'|'"
                          "||q||'|'||strftime('%%s', x))), 0) from %s" % t).fetchone()

    def merge(cur, d, new):
        rows = dict(db.execute("select case when c.a is null then 'inserted' when d.q > c.q then 'updated' "
                               "when d.q < c.q then 'stale' when d.line = c.line then 'unchanged' else 'conflict' end k, "
                               "count(*) from %s d left join %s c on c.a = d.a group by k" % (d, cur)).fetchall())
        db.execute("create table %s as select c.* from %s c where not exists (select 1 from %s d where d.a = c.a "
                   "and d.q > c.q) union all select d.* from %s d left join %s c on c.a = d.a where c.a is null or "
                   "d.q > c.q" % (new, cur, d, d, cur))
        return tuple(rows.get(k, 0) for k in OUT20)

    out = {}
    load("s0", "baseline.csv")
    out["baseline"] = ck("s0")
    for i, b in enumerate(B20, 1):
        load("d%d" % i, "delta-%s.csv" % b)
        out[b] = (merge("s%d" % (i - 1), "d%d" % i, "s%d" % i), ck("s%d" % i))
    prev = "s3"
    for i, b in enumerate(B20, 1):
        out["replay " + b] = merge(prev, "d%d" % i, "r%d" % i)
        prev = "r%d" % i
    out["replay differs"] = db.execute("select count(*) from (select * from r3 except select * from s3 union all "
                                       "select * from s3 except select * from r3)").fetchone()[0]
    out["profile"] = {(f, st): n for f, st, n in db.execute("select f, st, count(*) from s3 group by f, st")}
    load("m2", "delta-2026-03-07-mutation.csv")
    out["mutation"] = merge("s1", "m2", "ms2")
    load("e", "delta-empty.csv")
    out["empty"] = (merge("s0", "e", "es"), ck("es"))
    return out


def ch20():
    base = {r[0]: r for r in load20("baseline.csv")}
    deltas = {b: load20("delta-%s.csv" % b) for b in B20}
    check("ch20 A baseline rows, checksum", (len(base), sum(crc20(r) for r in base.values())), (500, 1026322772111))
    want_ck = {"2026-03-06": (525, 1084320155917), "2026-03-07": (550, 1140400487034),
               "2026-03-08": (575, 1193520414864)}
    st, states = base, {}
    for b in B20:
        st, c, _ = merge20(st, deltas[b])
        states[b] = st
        check("ch20 A %s outcomes" % b, tup(c), (25, 12, 3, 0, 0))
        check("ch20 A %s state rows, checksum" % b, (len(st), sum(crc20(r) for r in st.values())), want_ck[b])
    final = st
    rp, stale = final, []
    want_rp = {"2026-03-06": (0, 0, 38, 2, 0), "2026-03-07": (0, 0, 38, 2, 0), "2026-03-08": (0, 0, 40, 0, 0)}
    for b in B20:
        before = rp
        rp, c, _ = merge20(rp, deltas[b])
        stale += [r[0] for r in deltas[b] if r[0] in before and int(r[5]) < int(before[r[0]][5])]
        check("ch20 A replay %s" % b, tup(c), want_rp[b])
    check("ch20 A replay state equal", rp == final, True)
    check("ch20 A replay stale ids", sorted(stale), ["A20-0501", "A20-0502", "A20-0526", "A20-0527"])
    prof = Counter((r[2], r[4]) for r in final.values())
    want_prof = {"HX-BLK": (3, 163, 21, 3, 2), "HX-CBD": (3, 165, 18, 2, 4), "HX-PAR": (3, 165, 16, 3, 4)}
    statuses = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
    check("ch20 A final profile", {c: tuple(prof[(c, s)] for s in statuses) for c in want_prof} | {"cells": len(prof)},
          dict(want_prof, cells=15))
    named = {"A20-0001": "A20-0001,P20-0008,HX-BLK,2026-03-02T09:15:00Z,booked,100001,2026-03-05T14:00:00Z",
             "A20-0079": "A20-0079,P20-0254,HX-BLK,2026-03-05T15:45:00Z,did_not_attend,200101,2026-03-06T14:00:00Z",
             "A20-0526": "A20-0526,P20-0083,HX-BLK,2026-03-09T12:30:00Z,cancelled,400111,2026-03-08T14:00:00Z",
             "A20-0575": "A20-0575,P20-0126,HX-CBD,2026-03-13T16:45:00Z,booked,400025,2026-03-08T14:00:00Z"}
    check("ch20 A named after 2026-03-08", {k: ",".join(final[k]) for k in named}, named)
    check("ch20 A A20-0501 after 2026-03-06", ",".join(states["2026-03-06"]["A20-0501"]),
          "A20-0501,P20-0208,HX-PAR,2026-03-09T14:15:00Z,booked,200001,2026-03-06T14:00:00Z")
    check("ch20 A20-0001 unix_seconds", (secs(base["A20-0001"][3]), secs(base["A20-0001"][6])),
          (1772442900, 1772719200))
    m1, c1, _ = merge20(base, deltas["2026-03-06"])
    _, c2, ids = merge20(m1, load20("delta-2026-03-07-mutation.csv"))
    check("ch20 A mutation 2026-03-07 outcomes, conflict ids", (tup(c2), ids), ((25, 12, 2, 0, 1), ["A20-0079"]))
    e, ce, _ = merge20(base, load20("delta-empty.csv"))
    check("ch20 A empty", (tup(ce), len(e), sum(crc20(r) for r in e.values())), ((0, 0, 0, 0, 0), 500, 1026322772111))
    # experiments and negative cases (derivation A variants)
    rows = list(base.values())
    res = []
    for _run in (1, 2):
        for b in B20:
            rows += deltas[b]
        res.append((len(rows), len({r[0] for r in rows})))
    check("ch20 3a appended rows, distinct after one and two runs", res, [(620, 575), (740, 575)])
    r1, c, _ = merge20(final, deltas["2026-03-06"], "arrival")
    check("ch20 3d extract-always-wins on as-of-2026-03-08", (tup(c), sorted(k for k in final if r1[k] != final[k])),
          ((0, 2, 38, 0, 0), ["A20-0501", "A20-0502"]))
    rp, got = final, []
    for b in B20:
        rp, c, _ = merge20(rp, deltas[b], "arrival")
        got.append((c["updated"], c["unchanged"], c["stale"]))
    check("ch20 n2 replay updated / unchanged / stale", (got, rp == final), ([(2, 38, 0), (4, 36, 0), (2, 38, 0)], True))
    _, c6, _ = merge20(m1, load20("delta-2026-03-07-mutation.csv"), "seqonly")
    check("ch20 n6 mutation 2026-03-07 sequence only", tup(c6), (25, 12, 3, 0, 0))
    # derivation B
    b_ = sqlite20()
    check("ch20 B baseline", b_["baseline"], (500, 1026322772111))
    for b in B20:
        check("ch20 B %s" % b, b_[b], ((25, 12, 3, 0, 0), want_ck[b]))
        check("ch20 B replay %s" % b, b_["replay " + b], want_rp[b])
    check("ch20 B replay differs", b_["replay differs"], 0)
    check("ch20 B final profile", {c: tuple(b_["profile"].get((c, s), 0) for s in statuses) for c in want_prof},
          want_prof)
    check("ch20 B mutation 2026-03-07", b_["mutation"], (25, 12, 2, 0, 1))
    check("ch20 B empty", b_["empty"], ((0, 0, 0, 0, 0), (500, 1026322772111)))


# Chapter 21 -------------------------------------------------------------------------------------
D21 = os.path.join("data", "healix", "ch21")
OUT21 = ("duplicate", "superseded", "inserted", "updated", "unchanged", "stale", "conflict")


def load21(name):
    with open(os.path.join(D21, name), encoding="utf-8") as fh:
        lines = fh.read().split("\n")
    assert lines[-1] == ""
    return [ln.split(",") for ln in lines[1:-1]]


def prepare21(rows):
    """Section 21.5.4 in plain Python: (latest lines, duplicate, superseded, conflict, conflict ids)."""
    copies = Counter(tuple(r) for r in rows)
    by = {}
    for r in copies:
        by.setdefault(r[0], []).append(r)
    latest, sup, conf, ids = [], 0, 0, []
    for k, rs in by.items():
        top = max(int(r[5]) for r in rs)
        tops = [r for r in rs if int(r[5]) == top]
        sup += len(rs) - len(tops)
        if len(tops) > 1:
            conf += len(tops)
            ids.append(k)
        else:
            latest.append(list(tops[0]))
    return latest, sum(v - 1 for v in copies.values()), sup, conf, sorted(ids)


def merge21(state, rows, cond="gt", prep=True):
    """One batch: prepare, classify (Chapter 20's rule), MERGE (cond gt = the rule; none = always update)."""
    if prep:
        latest, dup, sup, pconf, ids = prepare21(rows)
    else:
        latest, dup, sup, pconf, ids = [list(r) for r in rows], 0, 0, 0, []
    new, c, cids = merge20(state, latest)
    out = dict(duplicate=dup, superseded=sup, inserted=c["inserted"], updated=c["updated"],
               unchanged=c["unchanged"], stale=c["stale"], conflict=pconf + c["conflict"])
    if cond == "none":
        new = dict(state)
        for r in latest:
            new[r[0]] = r
    return new, tuple(out[o] for o in OUT21), sorted(ids + cids)


def summary21(st, utc=False):
    from datetime import timedelta
    out = Counter()
    for r in st.values():
        t = datetime.strptime(r[3], "%Y-%m-%dT%H:%M:%SZ") + (timedelta(0) if utc else timedelta(hours=11))
        out[(t.date().isoformat(), r[2], r[4])] += 1
    return out


def changes21(before, after, utc=False, inner=False):
    a, b = summary21(before, utc), summary21(after, utc)
    keys = (set(a) & set(b)) if inner else (set(a) | set(b))
    return sorted((k, a.get(k, 0), b.get(k, 0)) for k in keys if a.get(k, 0) != b.get(k, 0))


def ck21(st):
    return (len(st), sum(crc20(r) for r in st.values()))


def ch21():
    from zoneinfo import ZoneInfo
    syd = ZoneInfo("Australia/Sydney")
    march = [datetime(2026, 3, d, h) for d in range(1, 32) for h in (0, 12)]
    check("ch21 RA-9 Sydney offset in March 2026 (zoneinfo)",
          sorted({syd.utcoffset(t).total_seconds() / 3600 for t in march}), [11.0])
    files = [("baseline", load20("baseline.csv"))] + [(b, load20("delta-%s.csv" % b)) for b in B20] + \
        [("2026-03-09", load21("delta-2026-03-09.csv"))]
    want = {"baseline": ((0, 0, 500, 0, 0, 0, 0), (500, 1026322772111)),
            "2026-03-06": ((0, 0, 25, 12, 3, 0, 0), (525, 1084320155917)),
            "2026-03-07": ((0, 0, 25, 12, 3, 0, 0), (550, 1140400487034)),
            "2026-03-08": ((0, 0, 25, 12, 3, 0, 0), (575, 1193520414864)),
            "2026-03-09": ((1, 4, 10, 15, 2, 5, 0), (585, 1226557233762))}
    st, versions = {}, [{}]
    for b, rows in files:
        st, c, _ = merge21(st, rows)
        versions.append(st)
        check("ch21 A %s outcomes; version rows, checksum" % b, (c, ck21(st)), want[b])
    v = versions
    rerun = {"baseline": (0, 0, 0, 0, 453, 47, 0), "2026-03-06": (0, 0, 0, 0, 38, 2, 0),
             "2026-03-07": (0, 0, 0, 0, 38, 2, 0), "2026-03-08": (0, 0, 0, 0, 40, 0, 0),
             "2026-03-09": (1, 4, 0, 0, 27, 5, 0)}
    for b, rows in files:
        check("ch21 A rerun %s at version 5" % b, merge21(v[5], rows)[1], rerun[b])
    got = [merge21(v[4], rows)[1] for b, rows in files[:4]]
    print("derived (not tabulated in Section 21.3) mutation rerun at version 4: %s" % got)
    check("ch21 A mutation rerun at version 4 (pack-derived, MISMATCHES)", got,
          [(0, 0, 0, 0, 468, 32, 0), (0, 0, 0, 0, 38, 2, 0), (0, 0, 0, 0, 38, 2, 0), (0, 0, 0, 0, 40, 0, 0)])
    ch = {k: changes21(v[k - 1], v[k]) for k in (2, 3, 4, 5)}
    check("ch21 A summary changes per version", {k: len(x) for k, x in ch.items()}, {2: 37, 3: 34, 4: 39, 5: 27})
    days = {2: "2026-03-06", 3: "2026-03-07", 4: "2026-03-08", 5: "2026-03-09"}
    check("ch21 A restatements per version", {k: sum(1 for x in ch[k] if x[0][0] < days[k]) for k in ch},
          {2: 12, 3: 14, 4: 18, 5: 17})
    r17 = [(x[0][0], x[0][1], x[0][2], x[1], x[2]) for x in ch[5] if x[0][0] < "2026-03-09"]
    check("ch21 A the seventeen restatements of 2026-03-09 (first, last)", (len(r17), r17[0], r17[-1]),
          (17, ("2026-03-03", "HX-BLK", "attended", 1, 3), ("2026-03-07", "HX-CBD", "booked", 11, 10)))
    prof = Counter((r[2], r[4]) for r in v[5].values())
    statuses = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
    check("ch21 A final profile", {c: tuple(prof[(c, s)] for s in statuses) for c in ("HX-BLK", "HX-CBD", "HX-PAR")},
          {"HX-BLK": (7, 160, 21, 4, 3), "HX-CBD": (9, 160, 18, 4, 4), "HX-PAR": (5, 166, 17, 3, 4)})
    full = {}
    for _, rows in files:
        for r in rows:
            if r[0] not in full or int(r[5]) > int(full[r[0]][5]):
                full[r[0]] = r
    check("ch21 A full recompute = version 5", full == v[5], True)
    check("ch21 A named A20-0576 / A20-0577 at version 5", (",".join(v[5]["A20-0576"]), ",".join(v[5]["A20-0577"])),
          ("A20-0576,P20-0133,HX-PAR,2026-03-16T08:00:00Z,cancelled,500201,2026-03-09T14:00:00Z",
           "A20-0577,P20-0140,HX-BLK,2026-03-24T09:15:00Z,rescheduled,500202,2026-03-09T14:00:00Z"))
    _, cm, ids = merge21(v[4], load21("delta-2026-03-09-mutation.csv"))
    check("ch21 A mutation 2026-03-09 outcomes, conflict ids", (cm, ids), ((1, 3, 9, 15, 2, 5, 2), ["A20-0577"]))
    e, ce, _ = merge21(v[1], load20("delta-empty.csv"))
    check("ch21 A empty", (ce, ck21(e)), ((0, 0, 0, 0, 0, 0, 0), (500, 1026322772111)))
    v6, c6, _ = merge21(v[5], load21("delta-2026-03-09-resend.csv"))
    ch6 = changes21(v[5], v6)
    check("ch21 A recover version 6", (c6, ck21(v6), len(ch6), sum(1 for x in ch6 if x[0][0] < "2026-03-09")),
          ((0, 0, 0, 20, 0, 0, 0), (585, 1225915380279), 14, 14))
    check("ch21 A recover version 7 = version 6 swapped", [(k, b, a) for k, a, b in changes21(v6, v[5])], ch6)
    # negative cases
    n2 = [len(changes21(v[k - 1], v[k], utc=True)) for k in (2, 3, 4, 5)]
    n2r = [sum(1 for x in changes21(v[k - 1], v[k], utc=True) if x[0][0] < days[k]) for k in (2, 3, 4, 5)]
    check("ch21 n2 UTC date: rows per version, restated", (n2, sum(n2), n2r), ([38, 37, 37, 27], 139, [16, 17, 18, 17]))
    n3 = [len(changes21(v[k - 1], v[k], inner=True)) for k in (2, 3, 4, 5)]
    n3r = [sum(1 for x in changes21(v[k - 1], v[k], inner=True) if x[0][0] < days[k]) for k in (2, 3, 4, 5)]
    check("ch21 n3 inner join: rows per version, restated", (n3, n3r), ([9, 20, 31, 11], [6, 8, 14, 11]))
    latest, _, _, _, _ = prepare21(load21("delta-2026-03-09-mutation.csv"))
    n4, c, _ = merge20(v[4], latest)
    check("ch21 n4 the gate open: inserted, updated, version 5", (c["inserted"], c["updated"], ck21(n4)),
          (9, 15, (584, 1224623695183)))
    n4full = {}
    for rows in [x[1] for x in files[:4]] + [load21("delta-2026-03-09-mutation.csv")]:
        for r in rows:
            if r[0] not in n4full or int(r[5]) > int(n4full[r[0]][5]):
                n4full[r[0]] = r
    print("derived n4: a full recompute over the files in effect has %d rows; the table %d (I1; MISMATCHES)"
          % (len(n4full), len(n4)))
    check("ch21 n5 restore to version 6: checksum", ck21(v6)[1], 1225915380279)
    s = {}
    for b, rows in files:
        s, _, _ = merge21(s, rows, cond="none")
    check("ch21 ex02 n2 no condition, nothing restored: version 5", ck21(s), (585, 1225829565963))
    check("ch21 ex02 n2 recompute differs", (sum(1 for k in v[5] if v[5][k] != s.get(k)), ",".join(s["A20-0153"])),
          (5, "A20-0153,P20-0172,HX-PAR,2026-03-04T08:15:00Z,booked,300901,2026-03-09T14:00:00Z"))
    s3, c3, _ = merge21(v[4], files[4][1], cond="none")
    check("ch21 3c the extract always wins from version 4", (sorted(k for k in v[5] if v[5][k] != s3[k])),
          ["A20-0153", "A20-0194", "A20-0235", "A20-0276", "A20-0317"])
    st2 = merge21(v[1], files[1][1], cond="none")[0]
    check("ch21 ex02 starter 2026-03-06: updated rows and restored baseline", (ck21(st2), ck21(v[1])),
          ((525, 1084320155917), (500, 1026322772111)))


def gold22(st, utc=False):
    """Chapter 22 gold: (cells, total, gold_checksum) of daily_summary(st); crc32 of 'date|clinic|status|n'."""
    import zlib
    g = summary21(st, utc)
    ck = sum(zlib.crc32(("%s|%s|%s|%d" % (k[0], k[1], k[2], n)).encode("utf-8")) for k, n in g.items())
    return (len(g), sum(g.values()), ck)


def ch22():
    files = [("baseline", load20("baseline.csv"))] + [(b, load20("delta-%s.csv" % b)) for b in B20] + \
        [("2026-03-09", load21("delta-2026-03-09.csv"))]
    bronze, rows, bronze_ck = [], 0, 0
    for _, fr in files:
        rows += len(fr)
        bronze_ck += sum(crc20(r) for r in fr)
        bronze.append((rows, bronze_ck))
    check("ch22 A bronze v0-v4 rows, checksums", bronze,
          [(500, 1026322772111), (540, 1113929016158), (580, 1200938516600), (620, 1277307318763),
           (657, 1367591794223)])
    mut = load21("delta-2026-03-09-mutation.csv")
    check("ch22 A mutation bronze v4 rows, checksum", (rows, bronze[3][1] + sum(crc20(r) for r in mut)),
          (657, 1368113083098))
    st, v = {}, []
    for _, fr in files:
        st = merge21(st, fr)[0]
        v.append(st)
    check("ch22 A gold v0-v4 cells, totals, checksums", [gold22(x) for x in v],
          [(24, 500, 51449930118), (52, 525, 113730470487), (66, 550, 145888023399), (74, 575, 159189683472),
           (90, 585, 190899860008)])
    ch = [changes21(v[k - 1], v[k]) for k in range(1, 5)]
    days = ("2026-03-06", "2026-03-07", "2026-03-08", "2026-03-09")
    check("ch22 A gold changes and restated per version",
          [(len(c), sum(1 for x in c if x[0][0] < d)) for c, d in zip(ch, days)],
          [(37, 12), (34, 14), (39, 18), (27, 17)])
    g3, g4 = summary21(v[3]), summary21(v[4])
    named = [("2026-03-02", "HX-BLK", "booked"), ("2026-03-04", "HX-BLK", "attended"),
             ("2026-03-04", "HX-BLK", "booked"), ("2026-03-07", "HX-CBD", "attended"),
             ("2026-03-07", "HX-CBD", "booked"), ("2026-03-16", "HX-PAR", "cancelled")]
    check("ch22 A named cells at gold v3 and v4", [(g3.get(k), g4.get(k)) for k in named],
          [(22, 22), (None, 2), (33, 30), (1, 2), (11, 10), (None, 1)])
    small = [n for n in g4.values() if n < 5]
    check("ch22 A small cells at v4 (recorded in the transcript)", (len(small), min(g4.values())), (58, 1))
    check("ch22 n5 UTC date: gold v0-v4 cells, checksums", [gold22(x, utc=True)[::2] for x in v],
          [(18, 41423518971), (45, 103621302873), (57, 131635570963), (68, 160847664229), (82, 197404021591)])
    first = sorted(g4)[0]
    check("ch22 3b the smallest staged cell of 2026-03-09-1 and the total without it", (first, g4[first], 585 - g4[first]),
          (("2026-03-02", "HX-BLK", "attended"), 1, 584))
    g0 = summary21(v[0])
    first0 = sorted(g0)[0]
    check("ch22 3b at the baseline (derivation; the chapter says total=477)", (first0, g0[first0], 500 - g0[first0]),
          (("2026-03-02", "HX-BLK", "booked"), 23, 477))
    c2 = len(files[4][1]) * 2
    check("ch22 n2 drill bronze: bronze v5 rows, checksum", (rows + len(files[4][1]),
                                                             bronze[4][1] + sum(crc20(r) for r in files[4][1])),
          (694, 1457876269683))
    print("derived n2 batch lines on the recovery: %d" % c2)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in CHAPTERS:
        sys.stderr.write("usage: s05_hand_calcs.py %s\n" % "|".join(CHAPTERS))
        return 2
    globals()[sys.argv[1]]()
    print("HAND CALCS %s: %d of %d match the chapter" % ("OK" if all(RESULTS) else "DIFFER", sum(RESULTS),
                                                         len(RESULTS)))
    return 0 if all(RESULTS) else 1


CHAPTERS = ("ch19", "ch20", "ch21", "ch22")

if __name__ == "__main__":
    sys.exit(main())
