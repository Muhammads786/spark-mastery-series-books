"""Expected values of F1-F10 (b2-ch29, b2-ch30) and of the framework files (b2-ch28), each derived twice.

(A) is plain Python over the fixture files. (B) loads the same files into SQLite and asks in SQL.
    python3 derive_incidents.py <fixtures folder>     prints the results as JSON and exits 1 when A and B differ
"""
import collections
import csv
import datetime as dt
import hashlib
import json
import os
import sqlite3
import sys

FX = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from incident_base import STATUSES, extract_lines, practice_week, zones  # noqa: E402

RESULTS = collections.OrderedDict()


def put(chapter, name, a, b):
    RESULTS.setdefault(chapter, []).append((name, json.loads(json.dumps(a)), json.loads(json.dumps(b))))


def text(path):
    with open(os.path.join(FX, path), encoding="utf-8", newline="") as handle:
        return handle.read()


def rows(path):
    return list(csv.DictReader(text(path).splitlines()))


def database(**tables):
    """An in-memory SQLite database: one table for each CSV file or list of rows; whole numbers become integers."""
    db = sqlite3.connect(":memory:")
    for name, source in tables.items():
        data = rows(source) if isinstance(source, str) else source
        columns = list(data[0])
        db.execute("CREATE TABLE %s (%s)" % (name, ", ".join('"%s"' % c for c in columns)))
        for r in data:
            db.execute("INSERT INTO %s VALUES (%s)" % (name, ",".join("?" * len(columns))),
                       [int(r[c]) if isinstance(r[c], str) and r[c].isdigit() else r[c] for c in columns])
    return db


def query(db, sql, *values):
    return [list(r) for r in db.execute(sql, values)]


# ---------- Chapter 28 ----------
def framework():
    for path, key, label in (("incident-lifecycle.json", "stages", "lifecycle stages"),
                             ("acceptance-criteria.json", "criteria", "acceptance criteria"),
                             ("post-incident-report-template.json", "questions", "post-incident report questions")):
        document = text("b2-ch28/" + path)
        count = sqlite3.connect(":memory:").execute("SELECT count(*) FROM json_each(?, ?)", (document, "$." + key)).fetchone()[0]
        put(28, label, len(json.loads(document)[key]), count)


# ---------- F1 ----------
def week_sql(lines):
    """Scheduled and attended of the practice week, from raw lines, in SQL. The offset rule is written by hand."""
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE l (a, p, f, ts, st, seq, ex)")
    for line in lines:
        cells = line.split(",")
        if len(cells) == 7:
            db.execute("INSERT INTO l VALUES (?,?,?,?,?,?,?)", cells)
    return query(db, """
      WITH v AS (SELECT * FROM l WHERE a <> '' AND f IN ('HX-BLK','HX-BNE','HX-CBD','HX-PAR') AND st IN %s
                   AND seq <> '' AND seq NOT GLOB '*[^0-9]*' AND ts GLOB '????-??-??T??:??:??Z' AND ex GLOB '????-??-??T??:??:??Z'),
           n AS (SELECT *, row_number() OVER (PARTITION BY a ORDER BY CAST(seq AS INTEGER) DESC) AS r FROM v),
           d AS (SELECT st, date(datetime(replace(replace(ts,'T',' '),'Z','')),
                   CASE WHEN f = 'HX-BNE' OR ts >= '2026-04-04T16:00:00Z' THEN '+10 hours' ELSE '+11 hours' END) AS day FROM n WHERE r = 1)
      SELECT count(*), sum(st = 'attended') FROM d WHERE day BETWEEN '2026-03-30' AND '2026-04-05'""" % (STATUSES,))[0]


def f1():
    contract = [c["name"] for c in json.loads(text("b2-ch29/F1/data-contract.json"))["columns"]]
    head = {k: text("b2-ch29/F1/delivered/part-%d.csv" % k).splitlines()[0].split(",") for k in (1, 2)}
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE c (n)")
    db.execute("CREATE TABLE d (n)")
    db.executemany("INSERT INTO c VALUES (?)", [(x,) for x in contract])
    db.executemany("INSERT INTO d VALUES (?)", [(x,) for x in head[2]])
    put(29, "F1 part-1: header equals the contract", head[1] == contract, ",".join(head[1]) == ",".join(contract))
    put(29, "F1 part-2: contract columns that are missing", sorted(set(contract) - set(head[2])),
        [r[0] for r in query(db, "SELECT n FROM c EXCEPT SELECT n FROM d ORDER BY 1")])
    put(29, "F1 part-2: columns that the contract does not have", sorted(set(head[2]) - set(contract)),
        [r[0] for r in query(db, "SELECT n FROM d EXCEPT SELECT n FROM c ORDER BY 1")])
    one, two = text("b2-ch29/F1/delivered/part-1.csv").splitlines()[1:], rows("b2-ch29/F1/delivered/part-2.csv")
    sql = database(p="b2-ch29/F1/delivered/part-2.csv", s="b2-ch29/F1/source-resend.csv")
    put(29, "F1 part-2: rows / rows whose sequence is not a whole number", [len(two), sum(not r["source_sequence"].isdigit() for r in two)],
        query(sql, "SELECT count(*), sum(source_sequence GLOB '*[^0-9]*') FROM p")[0])
    mapped, held = [], []
    for r in two:
        number = r["source_sequence"][4:]
        line = [r["appointment_id"], r["patient_id"], r["facility_code"], r["scheduled_start_utc"], r["appointment_status"], number,
                r["extracted_at_utc"]]
        (mapped if number.isdigit() else held).append(line)
    put(29, "F1 recovery: rows from part-1 / mapped from part-2 / held in quarantine", [len(one), len(mapped), len(held)],
        [len(one)] + query(sql, "SELECT sum(substr(source_sequence,5) NOT GLOB '*[^0-9]*'), sum(substr(source_sequence,5) GLOB '*[^0-9]*') FROM p")[0])
    put(29, "F1 rows in quarantine", sorted(x[0] for x in held),
        [r[0] for r in query(sql, "SELECT appointment_id FROM p WHERE substr(source_sequence,5) GLOB '*[^0-9]*' ORDER BY 1")])
    resent = {r["appointment_id"]: r["source_sequence"] for r in rows("b2-ch29/F1/source-resend.csv")}
    full = [r["source_sequence"][4:] if r["source_sequence"][4:].isdigit() else resent[r["appointment_id"]] for r in two]
    lines_two = [",".join([r["appointment_id"], r["patient_id"], r["facility_code"], r["scheduled_start_utc"], r["appointment_status"], s,
                           r["extracted_at_utc"]]) for r, s in zip(two, full)]
    lines_sql = [r[0] for r in query(sql, """SELECT p.appointment_id || ',' || patient_id || ',' || facility_code || ',' || scheduled_start_utc || ','
        || appointment_status || ',' || coalesce(s.source_sequence, substr(p.source_sequence,5)) || ',' || extracted_at_utc
        FROM p LEFT JOIN s ON s.appointment_id = p.appointment_id ORDER BY p.rowid""")]
    name = "extract-2026-03-31.csv"
    digest = [hashlib.sha256(("\n".join([",".join(contract)] + one + t) + "\n").encode()).hexdigest() for t in (lines_two, lines_sql)]
    put(29, "F1 recovered extract: SHA-256", *digest)
    put(29, "F1 recovered extract equals the reference extract of Book 1", digest[0] == hashlib.sha256(text("inputs/ch34/" + name).encode()).hexdigest(),
        digest[1] == hashlib.sha256(text("inputs/ch34/" + name).encode()).hexdigest())
    held_ids = {x[0] for x in held}
    for label, lines in (("after the failed night", one), ("with two rows in quarantine", one + [x for x in lines_two if x.split(",")[0] not in held_ids]),
                         ("after the resend", one + lines_two)):
        a = practice_week(FX, {name: lines})
        put(29, "F1 week: scheduled / attended " + label, [len(a), sum(r["status"] == "attended" for r in a)],
            week_sql([x for part in extract_lines(FX, {name: lines}).values() for x in part]))


# ---------- F2 ----------
def apply_ordered(table, events):
    """The highest sequence of each appointment wins; a delete stays as a marked row, so an old change cannot bring it back."""
    table = {k: list(v) for k, v in table.items()}
    for e in events:
        now = table.get(e["appointment_id"])
        if now is None or int(e["source_seq"]) > now[2]:
            gone = e["op"] == "D"
            table[e["appointment_id"]] = [e["facility_code"], now[1] if gone and now else e["status"], int(e["source_seq"]), gone]
    return table


def f2():
    before = {r["appointment_id"]: [r["facility_code"], r["status"], int(r["last_seq"]), r["is_deleted"] == "true"] for r in rows("b2-ch29/F2/table-before.csv")}
    events = rows("b2-ch29/F2/cdc-batch.csv")
    db = database(t="b2-ch29/F2/table-before.csv", e="b2-ch29/F2/cdc-batch.csv", x="b2-ch29/F2/contradiction.csv")
    count = collections.Counter(e["event_id"] for e in events)
    put(29, "F2 events delivered / distinct event_id", [len(events), len(count)], query(db, "SELECT count(*), count(DISTINCT event_id) FROM e")[0])
    put(29, "F2 event_id delivered more than once", sorted(k for k, n in count.items() if n > 1),
        [r[0] for r in query(db, "SELECT event_id FROM e GROUP BY event_id HAVING count(*) > 1 ORDER BY 1")])
    seen, highest, stale = set(), {}, []
    for e in events:
        if e["event_id"] not in seen and int(e["source_seq"]) < highest.get(e["appointment_id"], before.get(e["appointment_id"], [0, 0, 0])[2]):
            stale.append(e["event_id"])
        seen.add(e["event_id"])
        highest[e["appointment_id"]] = max(highest.get(e["appointment_id"], 0), int(e["source_seq"]))
    put(29, "F2 changes that arrived after a newer one", sorted(stale), [r[0] for r in query(db, """
        SELECT DISTINCT e.event_id FROM e WHERE NOT EXISTS (SELECT 1 FROM e p WHERE p.event_id = e.event_id AND p.arrival < e.arrival)
          AND e.source_seq < max(coalesce((SELECT max(p.source_seq) FROM e p WHERE p.appointment_id = e.appointment_id AND p.arrival < e.arrival), 0),
                                 coalesce((SELECT last_seq FROM t WHERE t.appointment_id = e.appointment_id), 0)) ORDER BY 1""")])
    changes = collections.defaultdict(set)
    for e in events:
        changes[e["appointment_id"]].add(e["event_id"])
    put(29, "F2 appointments with more than one genuine change", sorted(k for k, v in changes.items() if len(v) > 1),
        [r[0] for r in query(db, "SELECT appointment_id FROM e GROUP BY appointment_id HAVING count(DISTINCT event_id) > 1 ORDER BY 1")])
    naive = {k: v[1] for k, v in before.items()}
    for e in events:
        if e["op"] == "D":
            naive.pop(e["appointment_id"], None)
        else:
            naive[e["appointment_id"]] = e["status"]
    put(29, "F2 table when changes are applied in arrival order", sorted([k, v] for k, v in naive.items()), query(db, """
        SELECT k, coalesce((SELECT e.status FROM e WHERE e.appointment_id = k ORDER BY arrival DESC LIMIT 1), (SELECT status FROM t WHERE appointment_id = k))
        FROM (SELECT appointment_id AS k FROM t UNION SELECT appointment_id FROM e)
        WHERE coalesce((SELECT e.op FROM e WHERE e.appointment_id = k ORDER BY arrival DESC LIMIT 1), 'U') <> 'D' ORDER BY k"""))
    once = apply_ordered(before, events)
    db.create_function("yes", 1, lambda v: 1 if v == "true" else 0)
    step = """CREATE TABLE %s AS WITH w AS (SELECT *, row_number() OVER (PARTITION BY appointment_id ORDER BY source_seq DESC, arrival) AS r FROM e)
        SELECT coalesce(t.appointment_id, w.appointment_id) AS appointment_id, coalesce(t.facility_code, w.facility_code) AS facility_code,
          CASE WHEN w.r IS NULL OR w.source_seq <= coalesce(t.last_seq, 0) OR w.op = 'D' THEN t.status ELSE w.status END AS status,
          max(coalesce(t.last_seq, 0), coalesce(w.source_seq, 0)) AS last_seq,
          CASE WHEN w.r IS NULL OR w.source_seq <= coalesce(t.last_seq, 0) THEN t.gone ELSE w.op = 'D' END AS gone
        FROM %s t FULL OUTER JOIN (SELECT * FROM w WHERE r = 1) w ON w.appointment_id = t.appointment_id"""
    db.execute("CREATE TABLE t0 AS SELECT appointment_id, facility_code, status, last_seq, yes(is_deleted) AS gone FROM t")
    db.execute(step % ("t1", "t0"))
    db.execute(step % ("t2", "t1"))
    shape = lambda t: [[k, *t[k][:3], t[k][3]] for k in sorted(t)]
    read = lambda name: [r[:4] + [bool(r[4])] for r in query(db, "SELECT appointment_id, facility_code, status, last_seq, gone FROM %s ORDER BY 1" % name)]
    put(29, "F2 table after the ordered apply: id, clinic, status, last sequence, deleted", shape(once), read("t1"))
    put(29, "F2 replay of the same batch changes nothing", shape(apply_ordered(once, events)) == shape(once), read("t2") == read("t1"))
    other = rows("b2-ch29/F2/contradiction.csv")
    put(29, "F2 contradiction file: one sequence with two different contents", len({(e["appointment_id"], e["source_seq"]) for e in other}) < len({(e["appointment_id"], e["source_seq"], e["status"]) for e in other}),
        query(db, "SELECT count(*) > 0 FROM (SELECT 1 FROM x GROUP BY appointment_id, source_seq HAVING count(DISTINCT status) > 1)")[0][0] == 1)


# ---------- F3 ----------
def f3():
    need = json.loads(text("b2-ch29/F3/required-access.json"))
    held = {(r["object"], r["privilege"]) for r in rows("b2-ch29/F3/current-grants.csv") if r["principal"] == need["identity"]}
    db = database(g="b2-ch29/F3/current-grants.csv", s="b2-ch29/F3/stage-log.csv", c="b2-ch29/F3/policy-change-log.csv", n=need["required"], m=need["must_be_refused"])
    put(29, "F3 required but not granted", [[r["object"], r["privilege"]] for r in need["required"] if (r["object"], r["privilege"]) not in held],
        query(db, "SELECT n.object, n.privilege FROM n LEFT JOIN g ON g.principal = ? AND g.object = n.object AND g.privilege = n.privilege WHERE g.object IS NULL", need["identity"]))
    put(29, "F3 forbidden privileges that the identity holds", [[r["object"], r["privilege"]] for r in need["must_be_refused"] if (r["object"], r["privilege"]) in held],
        query(db, "SELECT m.object, m.privilege FROM m JOIN g ON g.principal = ? AND g.object = m.object AND g.privilege = m.privilege", need["identity"]))
    log = rows("b2-ch29/F3/stage-log.csv")
    put(29, "F3 completed stages / failed stage", [[r["stage"] for r in log if r["state"] == "SUCCEEDED"], [r["stage"] for r in log if r["state"] == "FAILED"]],
        [[r[0] for r in query(db, "SELECT stage FROM s WHERE state = ? ORDER BY time_utc", x)] for x in ("SUCCEEDED", "FAILED")])
    put(29, "F3 change that touched the identity", [[r["change_id"], r["action"], r["privilege"]] for r in rows("b2-ch29/F3/policy-change-log.csv") if r["principal"] == need["identity"]],
        query(db, "SELECT change_id, action, privilege FROM c WHERE principal = ?", need["identity"]))


# ---------- F4 ----------
def f4():
    bundle, env = (json.loads(text("b2-ch29/F4/" + n)) for n in ("bundle-variables.json", "deploy-environment.json"))
    target = bundle["targets"]["prod"]["variables"]["catalog"]
    put(29, "F4 catalog in the prod target / catalog after the runner's environment", [target, env["environment"].get("BUNDLE_VAR_catalog", target)],
        list(sqlite3.connect(":memory:").execute("SELECT json_extract(?, '$.targets.prod.variables.catalog'), coalesce(json_extract(?, '$.environment.BUNDLE_VAR_catalog'), json_extract(?, '$.targets.prod.variables.catalog'))",
             (json.dumps(bundle), json.dumps(env), json.dumps(bundle))).fetchone()))
    history = rows("b2-ch29/F4/table-history.csv")
    db = database(h="b2-ch29/F4/table-history.csv", a="b2-ch29/F4/dev-access-log.csv")
    put(29, "F4 dev tables written by the prod identity: table, version, rows", sorted([r["table"], int(r["version"]), int(r["rows_written"])] for r in history if r["table"].startswith("healix_dev.") and r["identity"] == "svc-healix-weekly"),
        query(db, "SELECT \"table\", version, rows_written FROM h WHERE \"table\" LIKE 'healix_dev.%' AND identity = 'svc-healix-weekly' ORDER BY 1"))
    put(29, "F4 newest prod write", max(r["time_utc"] for r in history if r["table"].startswith("healix_prod.")), query(db, "SELECT max(time_utc) FROM h WHERE \"table\" LIKE 'healix_prod.%'")[0][0])
    bad = {r["table"]: int(r["version"]) for r in history if r["table"].startswith("healix_dev.") and r["identity"] == "svc-healix-weekly"}
    put(29, "F4 dev tables with later valid writes (no plain restore)", sorted({r["table"] for r in history if r["table"] in bad and int(r["version"]) > bad[r["table"]]}),
        [r[0] for r in query(db, "SELECT DISTINCT l.\"table\" FROM h l JOIN h b ON b.\"table\" = l.\"table\" AND b.identity = 'svc-healix-weekly' AND l.version > b.version WHERE l.\"table\" LIKE 'healix_dev.%' ORDER BY 1")])
    first = {r["table"]: r["time_utc"] for r in history if r["identity"] == "svc-healix-weekly" and r["table"] in bad}
    put(29, "F4 people who read contaminated dev tables", sorted({r["principal"] for r in rows("b2-ch29/F4/dev-access-log.csv") if r["table"] in first and r["time_utc"] >= first[r["table"]]}),
        [r[0] for r in query(db, "SELECT DISTINCT a.principal FROM a JOIN h ON h.\"table\" = a.\"table\" AND h.identity = 'svc-healix-weekly' AND a.time_utc >= h.time_utc ORDER BY 1")])


# ---------- F5 ----------
def f5():
    conf, events = json.loads(text("b2-ch30/F5/report-settings.json")), rows("b2-ch30/F5/events.csv")
    db = database(e="b2-ch30/F5/events.csv", z=[{"code": k, "zone": v} for k, v in zones(FX).items()])
    cut, delay = conf["report_cut_off_utc"], conf["watermark_delay_hours"]
    stamp = lambda s: dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
    first = {}
    for r in events:
        first.setdefault(r["event_id"], r)
    late = [r for r in first.values() if r["ingest_time_utc"] > cut]

    def in_week(r):
        hours = 10 if r["facility_code"] == "HX-BNE" or r["event_time_utc"] >= "2026-04-04T16:00:00Z" else 11
        return "2026-03-30" <= (stamp(r["event_time_utc"]) + dt.timedelta(hours=hours)).date().isoformat() <= "2026-04-05"

    def limit(r):
        return max(stamp(x["event_time_utc"]) for x in events if x["ingest_time_utc"] < r["ingest_time_utc"]) - dt.timedelta(hours=delay)
    groups = [sorted(r["event_id"] for r in late if in_week(r) and (stamp(r["event_time_utc"]) >= limit(r)) == inside) for inside in (True, False)]
    sql = """WITH f AS (SELECT e.*, min(ingest_time_utc) AS i FROM e GROUP BY event_id),
      k AS (SELECT *, date(replace(replace(event_time_utc,'T',' '),'Z',''), CASE WHEN facility_code='HX-BNE' OR event_time_utc >= '2026-04-04T16:00:00Z' THEN '+10 hours' ELSE '+11 hours' END) AS day,
        (SELECT strftime('%Y-%m-%dT%H:%M:%SZ', max(p.event_time_utc), '-DELAY hours') FROM e p WHERE p.ingest_time_utc < f.i) AS mark FROM f) """.replace("DELAY", str(delay))
    week = "day BETWEEN '2026-03-30' AND '2026-04-05'"
    groups_sql = [[r[0] for r in query(db, sql + "SELECT event_id FROM k WHERE i > ? AND " + week + " AND event_time_utc %s mark ORDER BY 1" % op, cut)] for op in (">=", "<")]
    put(30, "F5 late events of the week inside the watermark delay", groups[0], groups_sql[0])
    put(30, "F5 late events of the week beyond the watermark delay", groups[1], groups_sql[1])
    put(30, "F5 late events outside the reported week", sorted(r["event_id"] for r in late if not in_week(r)), [r[0] for r in query(db, sql + "SELECT event_id FROM k WHERE i > ? AND NOT " % () + "(" + week + ") ORDER BY 1", cut)])
    twice = collections.Counter(r["event_id"] for r in events)
    put(30, "F5 events delivered twice", sorted(k for k, n in twice.items() if n > 1), [r[0] for r in query(db, "SELECT event_id FROM e GROUP BY 1 HAVING count(*) > 1 ORDER BY 1")])
    tally = lambda items: [[c, sum(r["facility_code"] == c for r in items)] for c in sorted(zones(FX))]
    use = [r for r in first.values() if in_week(r) and r["event_type"] == "check_in"]
    count_sql = sql + "SELECT code, (SELECT count(*) FROM k WHERE facility_code = code AND event_type = 'check_in' AND " + week + " AND i <= ?) FROM z ORDER BY 1"
    put(30, "F5 attended as published", tally([r for r in use if r["ingest_time_utc"] <= cut]), query(db, count_sql, cut))
    put(30, "F5 published report equals the events known at the cut-off", tally([r for r in use if r["ingest_time_utc"] <= cut]) == [[r["facility_code"], int(r["attended"])] for r in rows("b2-ch30/F5/published-report.csv")],
        query(db, count_sql, cut) == [[r["facility_code"], int(r["attended"])] for r in rows("b2-ch30/F5/published-report.csv")])
    put(30, "F5 attended, corrected", tally(use), query(db, count_sql, "9999"))
    put(30, "F5 attended if every delivered line were counted", tally([r for r in events if in_week(r) and r["event_type"] == "check_in"]), query(db, """
        SELECT code, (SELECT count(*) FROM e WHERE facility_code = code AND event_type = 'check_in' AND date(replace(replace(event_time_utc,'T',' '),'Z',''),
        CASE WHEN facility_code='HX-BNE' OR event_time_utc >= '2026-04-04T16:00:00Z' THEN '+10 hours' ELSE '+11 hours' END) BETWEEN '2026-03-30' AND '2026-04-05') FROM z ORDER BY 1"""))


# ---------- F6 ----------
def f6():
    names = ["events-%02d.json" % k for k in range(1, 6)]
    landing = [dict(json.loads(line), file=n) for n in names for line in text("b2-ch30/F6/landing/" + n).splitlines()]
    after = [json.loads(line) for line in text("b2-ch30/F6/after-recovery/events-06.json").splitlines()]
    table = rows("b2-ch30/F6/destination-table.csv")
    db = database(l=landing, a=after, t="b2-ch30/F6/destination-table.csv", c="b2-ch30/F6/destination-commits.csv")
    ids, have = {r["event_id"] for r in landing}, {r["event_id"] for r in table}
    put(30, "F6 last committed batch / rows committed", [max(int(r["batch_id"]) for r in rows("b2-ch30/F6/destination-commits.csv")), len(table)],
        query(db, "SELECT (SELECT max(batch_id) FROM c WHERE state = 'COMMITTED'), (SELECT count(*) FROM t)")[0])
    put(30, "F6 landing files with no row in the table", sorted({r["file"] for r in landing} - {r["source_file"] for r in table}),
        [r[0] for r in query(db, "SELECT DISTINCT file FROM l EXCEPT SELECT source_file FROM t ORDER BY 1")])
    put(30, "F6 landing: lines / distinct events", [len(landing), len(ids)], query(db, "SELECT count(*), count(DISTINCT event_id) FROM l")[0])
    put(30, "F6 rows after a fresh start with a plain append", len(table) + len(landing), query(db, "SELECT (SELECT count(*) FROM t) + (SELECT count(*) FROM l)")[0][0])
    put(30, "F6 events lost if the stream starts only at new files", len(ids - have), query(db, "SELECT count(*) FROM (SELECT event_id FROM l EXCEPT SELECT event_id FROM t)")[0][0])
    put(30, "F6 rows after the recovery", len(ids | have), query(db, "SELECT count(*) FROM (SELECT event_id FROM l UNION SELECT event_id FROM t)")[0][0])
    put(30, "F6 rows after events-06.json", len(ids | have | {r["event_id"] for r in after}), query(db, "SELECT count(*) FROM (SELECT event_id FROM l UNION SELECT event_id FROM t UNION SELECT event_id FROM a)")[0][0])


# ---------- F7 ----------
def f7():
    runs, writes = rows("b2-ch30/F7/run-log.csv"), rows("b2-ch30/F7/partition-writes.csv")
    db = database(r="b2-ch30/F7/run-log.csv", w="b2-ch30/F7/partition-writes.csv")
    stamp = lambda s: dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
    pairs = [[a["run_id"], b["run_id"], int((min(stamp(a["end_utc"]), stamp(b["end_utc"])) - max(stamp(a["start_utc"]), stamp(b["start_utc"]))).total_seconds() // 60)]
             for i, a in enumerate(runs) for b in runs[i + 1:] if a["start_utc"] < b["end_utc"] and b["start_utc"] < a["end_utc"]]
    put(30, "F7 overlapping runs and shared minutes", pairs, query(db, """SELECT a.run_id, b.run_id, (min(strftime('%s', a.end_utc), strftime('%s', b.end_utc))
        - max(strftime('%s', a.start_utc), strftime('%s', b.start_utc))) / 60 FROM r a JOIN r b ON a.run_id < b.run_id
        WHERE a.start_utc < b.end_utc AND b.start_utc < a.end_utc ORDER BY 1, 2"""))
    over = [w for w in writes if w["mode"] == "OVERWRITE"]
    last = max(w["written_utc"] for w in over)
    newest = max(int(w["input_version"]) for w in over)
    state = [w for w in over if w["written_utc"] == last]
    good = [w for w in over if int(w["input_version"]) == newest]
    put(30, "F7 last writer / its input version / newest input version", [state[0]["run_id"], int(state[0]["input_version"]), newest],
        query(db, "SELECT run_id, input_version, (SELECT max(input_version) FROM w) FROM w WHERE mode = 'OVERWRITE' ORDER BY written_utc DESC LIMIT 1")[0])
    put(30, "F7 attended in the table now / with the newest input", [sum(int(w["attended"]) for w in s) for s in (state, good)],
        query(db, """SELECT (SELECT sum(attended) FROM w WHERE mode='OVERWRITE' AND written_utc = (SELECT max(written_utc) FROM w WHERE mode='OVERWRITE')),
                            (SELECT sum(attended) FROM w WHERE mode='OVERWRITE' AND input_version = (SELECT max(input_version) FROM w))""")[0])
    put(30, "F7 ledger: rows / sum for one partition", [sum(w["mode"] == "APPEND" for w in writes), sum(int(w["attended"]) for w in writes if w["mode"] == "APPEND")],
        query(db, "SELECT count(*), sum(attended) FROM w WHERE mode = 'APPEND'")[0])


# ---------- F8 ----------
def f8():
    registry, files = {r["attempt_token"]: r for r in rows("b2-ch30/F8/run-registry.csv")}, rows("b2-ch30/F8/staging-files.csv")
    db = database(g="b2-ch30/F8/run-registry.csv", f="b2-ch30/F8/staging-files.csv")
    groups = collections.defaultdict(list)
    for r in files:
        run = registry[r["path"].split("-", 2)[2][:-4]]
        kind = "live" if run["state"] == "RUNNING" else "committed" if run["published"] == "true" else "orphaned"
        groups[kind].append((run["run_id"], int(r["rows"])))
    a = [[k, sorted({x for x, _ in v}), len(v), sum(n for _, n in v)] for k, v in sorted(groups.items())]
    b = [[r[0], sorted(r[1].split(",")), r[2], r[3]] for r in query(db, """SELECT CASE WHEN state = 'RUNNING' THEN 'live' WHEN published = 'true' THEN 'committed' ELSE 'orphaned' END AS k,
        group_concat(DISTINCT run_id), count(*), sum(rows) FROM f JOIN g ON path LIKE '%-' || attempt_token || '.csv' GROUP BY k ORDER BY k""")]
    put(30, "F8 staging files by state: runs, files, rows", a, b)
    names = lambda ids: sum(int(r["rows"]) for r in files if any(r["path"].endswith(t + ".csv") for t in ids))
    put(30, "F8 rows of run-022 / run-023 / read by run-023", [names(["t-91c4"]), names(["t-b2e8"]), names(["t-91c4", "t-b2e8"])],
        [query(db, "SELECT sum(rows) FROM f WHERE " + w)[0][0] for w in ("path LIKE '%91c4%'", "path LIKE '%b2e8%'", "path LIKE '%weekly_pack%' AND modified_utc >= '2026-04-06'")])


# ---------- F9 ----------
def f9():
    data, desk = rows("b2-ch30/F9/appointments.csv"), rows("b2-ch30/F9/front-desk-totals.csv")
    db = database(o="b2-ch30/F9/appointments.csv", d="b2-ch30/F9/front-desk-totals.csv")
    db.execute("CREATE TABLE s AS SELECT appointment_id, facility_code, local_date, status, nullif(record_type, '') AS record_type FROM o")
    tally = lambda keep: [[c, sum(r["facility_code"] == c for r in keep), sum(r["facility_code"] == c and r["status"] == "attended" for r in keep)] for c in sorted(zones(FX))]
    shown = "SELECT facility_code, count(*), sum(status = 'attended') FROM s WHERE %s GROUP BY 1 ORDER BY 1"
    wrong, right = tally([r for r in data if r["record_type"] and r["record_type"] != "test"]), tally([r for r in data if r["record_type"] != "test"])
    put(30, "F9 rows read / without a record type / test rows", [len(data), sum(not r["record_type"] for r in data), sum(r["record_type"] == "test" for r in data)],
        query(db, "SELECT count(*), sum(record_type IS NULL), sum(coalesce(record_type, '') = 'test') FROM s")[0])
    wrong_sql, right_sql = query(db, shown % "record_type <> 'test'"), query(db, shown % "record_type IS NOT 'test'")
    put(30, "F9 report as published: clinic, scheduled, attended", wrong, wrong_sql)
    put(30, "F9 report after recovery", right, right_sql)
    total = lambda t: [sum(r[1] for r in t), sum(r[2] for r in t)]
    put(30, "F9 totals published / recovered: scheduled, attended", [total(wrong), total(right)], [total(wrong_sql), total(right_sql)])
    put(30, "F9 recovered report equals the front-desk totals", right == [[r["facility_code"], int(r["scheduled"]), int(r["attended"])] for r in desk],
        right_sql == query(db, "SELECT facility_code, scheduled, attended FROM d ORDER BY 1"))


# ---------- F10 ----------
def f10():
    home = {r["device_id"]: r["facility_code"] for r in rows("b2-ch30/F10/kiosks.csv")}
    db = database(k="b2-ch30/F10/kiosks.csv", w1="b2-ch30/F10/pings-week-1.csv", w2="b2-ch30/F10/pings-week-2.csv")
    for n in (1, 2):
        pings = {r["device_id"]: int(r["pings"]) for r in rows("b2-ch30/F10/pings-week-%d.csv" % n)}
        put(30, "F10 week %d: pings / largest device / its share in percent" % n, [sum(pings.values()), max(pings.values()), round(100 * max(pings.values()) / sum(pings.values()), 1)],
            query(db, "SELECT sum(pings), max(pings), round(100.0 * max(pings) / sum(pings), 1) FROM w%d" % n)[0])
        put(30, "F10 week %d: pings for each clinic" % n, [[c, sum(v for d, v in pings.items() if home[d] == c)] for c in sorted(set(home.values()))],
            query(db, "SELECT facility_code, sum(pings) FROM w%d JOIN k USING (device_id) GROUP BY 1 ORDER BY 1" % n))
    put(30, "F10 week 2: rows for each salt of the largest device, 16 salts, at most", -(-805000 // 16), query(db, "SELECT (max(pings) + 15) / 16 FROM w2")[0][0])


for step in (framework, f1, f2, f3, f4, f5, f6, f7, f8, f9, f10):
    step()

if __name__ == "__main__":
    print(json.dumps({str(c): [{"name": n, "a": a, "b": b, "agree": a == b} for n, a, b in items] for c, items in RESULTS.items()}, indent=1))
    sys.exit(0 if all(a == b for items in RESULTS.values() for _, a, b in items) else 1)
