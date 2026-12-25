"""Derive the two weekly packs of the platform labs b2-ch28 to b2-ch30 twice: (A) in plain Python and (B) in SQLite.

    python3 derive_packs.py [fixtures folder]

The full pack uses all practice extracts. The early pack leaves out extract-2026-04-05.csv. The manifest text of each derivation is
hashed, so one difference in a count, an input or a table gives another pack name. No Spark is used.
"""
import csv
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

FX = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IN = os.path.join(FX, "inputs", "ch34")
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
REASONS = ["columns", "id", "facility", "timestamp", "status", "sequence"]
STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
DAYS = [(dt.date(2026, 3, 30) + dt.timedelta(n)).isoformat() for n in range(7)]
WEEKLY = "local_date,facility_code,status,appointments\n"
CLINIC = "facility_code,facility_name,scheduled,attended,did_not_attend,cancelled,rescheduled,booked,patients,dna_rate_pct\n"
QUARANTINE = "file,line,reason,text\n"


def sha(text):
    return hashlib.sha256(text if isinstance(text, bytes) else text.encode("utf-8")).hexdigest()


def content(name):
    with open(os.path.join(IN, name), "rb") as handle:
        return handle.read()


def facilities():
    return list(csv.DictReader(content("facilities.csv").decode("utf-8").splitlines()))


def local_date(stamp, zone):
    moment = dt.datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    return moment.astimezone(ZoneInfo(zone)).date().isoformat()


def rate(missed, attended):
    return str((Decimal(100 * missed) / (missed + attended)).quantize(Decimal("0.1"), ROUND_HALF_UP))


def result(files, counts, texts, attended):
    inputs = [{"file": f, "lines": content(f).count(b"\n") - 1, "sha256": sha(content(f))} for f in files]
    outputs = {name: {"rows": text.count("\n") - 1, "sha256": sha(text)} for name, text in texts.items()}
    manifest = json.dumps({"counts": counts, "inputs": inputs, "outputs": outputs, "week": {"end": DAYS[-1], "start": DAYS[0]}},
                          sort_keys=True, separators=(",", ":")) + "\n"
    return {"pack": "pack-" + sha(manifest)[:12], "manifest_sha256": sha(manifest), "counts": counts, "attended": attended}


def in_python(files):
    zone = {f["facility_code"]: f["timezone"] for f in facilities()}
    lines, refused, versions, valid = 0, [], {}, 0
    for name in files:
        if name == "facilities.csv":
            continue
        for number, text in enumerate(content(name).decode("utf-8").split("\n")[1:-1], 2):
            lines += 1
            c = text.split(",")
            why = ("columns" if len(c) != 7 else "id" if not c[0] else "facility" if c[2] not in zone else
                   "timestamp" if not (STAMP.match(c[3]) and STAMP.match(c[6])) else "status" if c[4] not in STATUSES else
                   "sequence" if not c[5].isdigit() else None)
            if why:
                refused.append((name, number, why, text))
            else:
                valid += 1
                versions.setdefault((c[0], int(c[5])), c)
    latest = {}
    for (key, number), c in sorted(versions.items()):
        latest[key] = c
    dated = [(local_date(c[3], zone[c[2]]), c) for c in latest.values()]
    week = [(day, c) for day, c in dated if day in DAYS]
    weekly = WEEKLY + "".join("%s,%s,%s,%d\n" % (d, f, s, sum(1 for day, c in week if (day, c[2], c[4]) == (d, f, s)))
                              for d in DAYS for f in sorted(zone) for s in STATUSES)
    clinic = CLINIC
    for f in sorted(facilities(), key=lambda r: r["facility_code"]):
        mine = [c for _, c in week if c[2] == f["facility_code"]]
        n = {s: sum(1 for c in mine if c[4] == s) for s in STATUSES}
        clinic += ",".join(map(str, [f["facility_code"], f["facility_name"], len(mine), n["attended"], n["did_not_attend"], n["cancelled"], n["rescheduled"],
                                     n["booked"], len({c[1] for c in mine}), rate(n["did_not_attend"], n["attended"])])) + "\n"
    counts = {"appointments": len(week), "duplicates": valid - len(versions), "lines": lines, "outside_week": len(dated) - len(week),
              "quarantined": {r: sum(1 for x in refused if x[2] == r) for r in REASONS}, "superseded": len(versions) - len(latest)}
    texts = {"clinic_week": clinic, "quarantine": QUARANTINE + "".join("%s,%d,%s,%s\n" % r for r in sorted(refused)), "weekly_summary": weekly}
    return result(files, counts, texts, sum(1 for _, c in week if c[4] == "attended"))


def in_sqlite(files):
    db = sqlite3.connect(":memory:")
    db.create_function("part", 2, lambda text, n: text.split(",")[n] if n <= text.count(",") else None)
    db.create_function("is_stamp", 1, lambda text: int(bool(STAMP.match(text or ""))))
    db.create_function("local_date", 2, local_date)
    db.create_function("rate", 2, rate)
    db.execute("CREATE TABLE fac (code TEXT, name TEXT, zone TEXT)")
    db.executemany("INSERT INTO fac VALUES (?, ?, ?)", [(f["facility_code"], f["facility_name"], f["timezone"]) for f in facilities()])
    db.execute("CREATE TABLE raw (file TEXT, line INT, text TEXT)")
    for name in files:
        if name != "facilities.csv":
            db.executemany("INSERT INTO raw VALUES (?, ?, ?)", [(name, n, t) for n, t in enumerate(content(name).decode("utf-8").split("\n")[1:-1], 2)])
    db.executescript("""
        CREATE TABLE checked AS SELECT *, CASE WHEN length(text) - length(replace(text, ',', '')) <> 6 THEN 'columns' WHEN part(text, 0) = '' THEN 'id'
          WHEN part(text, 2) NOT IN (SELECT code FROM fac) THEN 'facility' WHEN NOT (is_stamp(part(text, 3)) AND is_stamp(part(text, 6))) THEN 'timestamp'
          WHEN part(text, 4) NOT IN ('attended', 'booked', 'cancelled', 'did_not_attend', 'rescheduled') THEN 'status'
          WHEN part(text, 5) = '' OR part(text, 5) GLOB '*[^0-9]*' THEN 'sequence' END AS why FROM raw;
        CREATE TABLE version AS SELECT DISTINCT part(text, 0) AS id, part(text, 1) AS patient, part(text, 2) AS code, part(text, 3) AS starts, part(text, 4) AS status,
          CAST(part(text, 5) AS INT) AS seq FROM checked WHERE why IS NULL;
        CREATE TABLE latest AS SELECT v.*, local_date(starts, zone) AS day FROM version v JOIN fac USING (code) WHERE seq = (SELECT max(seq) FROM version w WHERE w.id = v.id);
        CREATE TABLE week AS SELECT * FROM latest WHERE day BETWEEN '2026-03-30' AND '2026-04-05';
        CREATE TABLE days (day TEXT); CREATE TABLE statuses (status TEXT);""")
    db.executemany("INSERT INTO days VALUES (?)", [(d,) for d in DAYS])
    db.executemany("INSERT INTO statuses VALUES (?)", [(s,) for s in STATUSES])

    def one(sql):
        return db.execute(sql).fetchone()[0]

    def table(header, sql):
        return header + "".join(",".join(map(str, row)) + "\n" for row in db.execute(sql))
    texts = {
        "clinic_week": table(CLINIC, """SELECT code, name, count(*), sum(status = 'attended'), sum(status = 'did_not_attend'), sum(status = 'cancelled'), sum(status = 'rescheduled'),
            sum(status = 'booked'), count(DISTINCT patient), rate(sum(status = 'did_not_attend'), sum(status = 'attended')) FROM week JOIN fac USING (code) GROUP BY code ORDER BY code"""),
        "quarantine": table(QUARANTINE, "SELECT file, line, why, text FROM checked WHERE why IS NOT NULL ORDER BY file, line"),
        "weekly_summary": table(WEEKLY, """SELECT d.day, code, s.status, (SELECT count(*) FROM week w WHERE w.day = d.day AND w.code = fac.code AND w.status = s.status)
            FROM days d, fac, statuses s ORDER BY 1, 2, 3""")}
    counts = {"appointments": one("SELECT count(*) FROM week"), "lines": one("SELECT count(*) FROM raw"),
              "duplicates": one("SELECT (SELECT count(*) FROM checked WHERE why IS NULL) - (SELECT count(*) FROM version)"),
              "outside_week": one("SELECT (SELECT count(*) FROM latest) - (SELECT count(*) FROM week)"),
              "superseded": one("SELECT (SELECT count(*) FROM version) - (SELECT count(*) FROM latest)"),
              "quarantined": {r: one("SELECT count(*) FROM checked WHERE why = '%s'" % r) for r in REASONS}}
    return result(files, counts, texts, one("SELECT count(*) FROM week WHERE status = 'attended'"))


def derive():
    files = sorted(os.listdir(IN))
    found = []
    for name, chosen in (("full pack", files), ("early pack, without extract-2026-04-05.csv", [f for f in files if f != "extract-2026-04-05.csv"])):
        a, b = in_python(chosen), in_sqlite(chosen)
        found += [("%s: %s" % (name, key), a[key], b[key]) for key in ("pack", "manifest_sha256", "counts", "attended")]
    return found


if __name__ == "__main__":
    FOUND = derive()
    print(json.dumps([{"name": n, "a": a, "b": b, "agree": a == b} for n, a, b in FOUND], indent=1))
    sys.exit(0 if all(a == b for _, a, b in FOUND) else 1)
