"""S09 plain-Python hand calculations (no Spark, no healix_pipeline import): the chapters' expected values recomputed
from the files' bytes and compared with the constants the verified listings hold.
    python tools/s09_hand_calcs.py ch31|ch32|ch33
Ch31: first delivery (smallest emitted_at_utc per event_id), the configured clinics, one-hour windows of event time,
hour_local in Australia/Sydney; the run manifest's canonical bytes; scenarios a-e, empty, 3d (0.31.1), 3h (2 partitions).
Ch32: the totals the job tests hold (B_HOURS, per clinic, c) and the two manifest SHA-256 values.
Ch33: the run records and reports of Section 33.3 (and the exercises), as canonical JSON and text, against the
verifier's constants and the specification's SHA-256 values. Exit 0 when every line matches, 1 otherwise.
"""
import ast
import hashlib
import json
import pathlib
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

SYD = ZoneInfo("Australia/Sydney")
SIX = ["data/healix/ch29/events-%02d.json" % n for n in range(1, 7)]
TEST = SIX + ["data/healix/ch30/events-07.json", "data/healix/ch30/events-08.json"]
ALL3 = ["HX-BLK", "HX-CBD", "HX-PAR"]
RESULTS = []


def ok(name, got, want):
    good = got == want
    RESULTS.append(good)
    print("%-6s %s: %s%s" % ("MATCH" if good else "DIFFER", name, got if not isinstance(got, (dict, Counter)) else "(%d keys)" % len(got),
                             "" if good else " expected %s" % (want,)))


def constants(path, names):
    tree = ast.parse(pathlib.Path(path).read_text(encoding="utf-8"))
    out = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id in names:
                out[node.targets[0].id] = ast.literal_eval(node.value)
    return out


def utc(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def table(files, clinics):
    first = {}
    for f in files:
        for line in pathlib.Path(f).read_text(encoding="utf-8").splitlines():
            e = json.loads(line)
            k = e["event_id"]
            if k not in first or utc(e["emitted_at_utc"]) < utc(first[k]["emitted_at_utc"]):
                first[k] = e
    c = Counter()
    for e in first.values():
        if e["facility_code"] in clinics:
            t = utc(e["event_time_utc"]).replace(minute=0, second=0)
            c[(t.astimezone(SYD).strftime("%Y-%m-%d %H:%M"), e["facility_code"], e["status"])] += 1
    return c


def manifest(profile, files, clinics, partitions, rows, events, version="0.31.0"):
    inputs = []
    for p in files:
        data = pathlib.Path(p).read_bytes()
        inputs.append({"lines": len(data.decode("utf-8").splitlines()), "path": p, "sha256": hashlib.sha256(data).hexdigest()})
    m = {"config": {"app_name": "healix-hourly", "clinics": sorted(set(clinics)), "input_files": list(files),
                    "profile": profile, "session_time_zone": "UTC", "shuffle_partitions": partitions},
         "inputs": inputs, "package": {"name": "healix-pipeline", "version": version},
         "result": {"events": events, "rows": rows, "table": "hourly_status_counts"}, "spark_version": "4.1.1"}
    return hashlib.sha256((json.dumps(m, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode()).hexdigest()


def table_of(text):
    rows = Counter()
    for item in text.replace("\n", " ").split(","):
        item = item.strip()
        if item:
            h, f, s, e = item.split("|")
            rows[("2026-" + h, "HX-" + f, s)] = int(e)
    return rows


SCEN = {"a": ("dev", SIX, ALL3, 4), "b": ("test", TEST, ALL3, 4), "c": ("test", TEST, ["HX-CBD"], 4),
        "d": ("test", TEST, ["HX-BLK", "HX-PAR"], 4), "e": ("test", TEST, ALL3, 8),
        "empty": ("empty", ["data/healix/ch29/events-empty.json"], ALL3, 4)}


def ch31():
    k = constants("labs/ch31/verify_packaging.py", {"EXPECTED_ROWS", "MANIFEST_SHA", "TABLE_A", "TABLE_B"})
    for x, (profile, files, clinics, parts) in SCEN.items():
        t = table(files, clinics)
        rows, events = len(t), sum(t.values())
        ok("ch31 %s rows, events" % x, (rows, events), tuple(k["EXPECTED_ROWS"][x]))
        ok("ch31 %s manifest" % x, manifest(profile, files, clinics, parts, rows, events), k["MANIFEST_SHA"][x])
        if x in ("a", "b"):
            ok("ch31 %s table = TABLE_%s" % (x, x.upper()), t, table_of(k["TABLE_" + x.upper()]))
    t = table(TEST, ALL3)
    ok("ch31 3h manifest (2 partitions)", manifest("test", TEST, ALL3, 2, len(t), sum(t.values()))[:8] + "..." +
       manifest("test", TEST, ALL3, 2, len(t), sum(t.values()))[-6:], "09d0e478...cbd5e7")
    a = table(SIX, ALL3)
    m = manifest("dev", SIX, ALL3, 4, len(a), sum(a.values()), version="0.31.1")
    ok("ch31 3d manifest a with 0.31.1", m[:8] + "..." + m[-4:], "3732d8ee...7fed")


def ch32():
    src = pathlib.Path("labs/ch32/tests/test_job.py").read_text(encoding="utf-8")
    k = constants("labs/ch32/tests/test_job.py", {"B_HOURS"})
    e = constants("labs/ch32/tests/healix_expected.py", {"B_SHA", "C_SHA"})
    b = table(TEST, ALL3)
    hours, clinics = Counter(), Counter()
    for (h, f, _), n in b.items():
        hours[h] += n
        clinics[f] += n
    ok("ch32 B_HOURS (test_run_b)", dict(hours), k["B_HOURS"])
    ok("ch32 per clinic (test_run_b)", dict(clinics), {"HX-BLK": 156, "HX-CBD": 158, "HX-PAR": 158})
    ok("ch32 per-clinic literal present in test_job.py", '{"HX-BLK": 156, "HX-CBD": 158, "HX-PAR": 158}' in src, True)
    ok("ch32 b rows, events", (len(b), sum(b.values())), (96, 472))
    c = table(TEST, ["HX-CBD"])
    ok("ch32 c rows, events", (len(c), sum(c.values())), (31, 158))
    ok("ch32 B_SHA", manifest("test", TEST, ALL3, 4, 96, 472), e["B_SHA"])
    ok("ch32 C_SHA", manifest("test", TEST, ["HX-CBD"], 4, 31, 158), e["C_SHA"])


def canon(d):
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def S(h):
    return "2026-04-08T%02d:00:00Z" % h


def record(slot, status, attempt, code, rows=None, events=None, sha=None, alert=None):
    return (canon({"alert": alert, "attempt": attempt, "events": events, "job_exit_code": code, "manifest_sha256": sha,
                   "package_version": "0.31.0", "rows": rows, "slot": slot, "status": status}) + "\n").encode()


def report(profile, rows_of_slots, open_alerts):
    D = "\u2014"
    out = ["# Healix hourly job: schedule report", "",
           "Schedule: every 60 minutes from %s; profile %s; approved package 0.31.0" % (S(2), profile), "",
           "| Slot (UTC) | Status | Attempts | Rows | Events | Manifest |", "|---|---|---|---|---|---|"]
    for slot, status, attempts, rows, events, sha in rows_of_slots:
        sh = "%s\u2026%s" % (sha[:8], sha[-4:]) if sha else D
        out.append("| %s | %s | %d | %s | %s | %s |" % (slot, status, attempts, D if rows is None else rows,
                                                        D if events is None else events, sh))
    out += ["", "Open alerts: %d" % len(open_alerts)] + ["- %s %s: %s" % a for a in open_alerts]
    data = ("\n".join(out) + "\n").encode()
    return len(data), hashlib.sha256(data).hexdigest()


def ch33():
    B = "691abd8d78b8c3ee14020f3ff8612c6c5cd64a56cf342a668522322034a6ea6a"
    E = "68e2e1000bf99e595a8955d91c223ed31313400eb7f9ab2bffb472e402b9b60c"
    C = "2091b6e8a50e83fb5d043730d83f7a8fb5ac1daa92a8d4299c81ef9a3a31ff8c"
    k = constants("labs/ch33/verify_schedule.py", {"RECORDS", "REPORT"})
    R = {k2: tuple(v) for k2, v in k["RECORDS"]["normal"].items()}
    mine = {"2026-04-08T0200Z.json": record(S(2), "ok", 1, 0, 96, 472, B),
            "2026-04-08T0300Z.json": record(S(3), "ok", 1, 0, 96, 472, B),
            "2026-04-08T0400Z.json": record(S(4), "ok", 2, 0, 96, 472, B),
            "2026-04-08T0500Z.json": record(S(5), "failed", 1, None, alert="GATE")}
    for name, data in mine.items():
        ok("ch33 normal record %s (bytes, sha256)" % name, (len(data), hashlib.sha256(data).hexdigest()), R[name])
    gate = (S(5), "GATE", "installed package is not the approved wheel")
    normal = [(S(2), "ok", 1, 96, 472, B), (S(3), "ok", 1, 96, 472, B), (S(4), "ok", 2, 96, 472, B),
              (S(5), "failed", 1, None, None, None)]
    ok("ch33 normal report", report("test", normal, [gate]), tuple(k["REPORT"]["normal"]))
    data = record(S(2), "ok", 1, 0, 0, 0, E)
    ok("ch33 empty record", (len(data), hashlib.sha256(data).hexdigest()), tuple(k["RECORDS"]["empty"]["2026-04-08T0200Z.json"]))
    ok("ch33 empty report", report("empty", [(S(2), "ok", 1, 0, 0, E)], []), tuple(k["REPORT"]["empty"]))
    data = record(S(2), "failed", 1, 1, alert="CONTRACT")
    ok("ch33 mutation record", (len(data), hashlib.sha256(data).hexdigest()),
       tuple(k["RECORDS"]["mutation"]["2026-04-08T0200Z.json"]))
    line = "CONTRACT FAILED: events-08-mutation.json:6 E30-0036 differs in [status] from events-07.json"
    ok("ch33 mutation report", report("mutation", [(S(2), "failed", 1, None, None, None)], [(S(2), "CONTRACT", line)]),
       tuple(k["REPORT"]["mutation"]))
    ok("ch33 3f fresh report sha256", report("test", [], [])[1],
       "79c7287567e1bd79abe070d0481f7f8bea153bd5673a773cb3bfc836acee7d13")
    # ex01 n1: 04:00 ok with job exit 2; ex01 n2: scenario c in every ok slot; ex02 starter: 04:00 failed, 05:00 missed.
    data = record(S(4), "ok", 1, 2)
    ok("ch33 ex01 n1 record 0400", (len(data), hashlib.sha256(data).hexdigest()),
       (165, "9ed1145ded2c6e12fa2fe58ed6d200eee4497d08b6b20afe4fb7b4c68e4e130a"))
    n1 = [(S(2), "ok", 1, 96, 472, B), (S(3), "ok", 1, 96, 472, B), (S(4), "ok", 1, None, None, None),
          (S(5), "failed", 1, None, None, None)]
    ok("ch33 ex01 n1 report", report("test", n1, [gate]), (542, "159566b87755a3072e12680b43d61a215e5875e5b9e0eb38e52979f208975195"))
    n2 = [(S(2), "ok", 1, 31, 158, C), (S(3), "ok", 1, 31, 158, C), (S(4), "ok", 2, 31, 158, C),
          (S(5), "failed", 1, None, None, None)]
    ok("ch33 ex01 n2 report", report("test", n2, [gate]), (553, "7cdb43e0c2099adbc13b5ca73849a31a984e63ca9fe9d9079a7f88b45322c790"))
    for slot, attempt, prefix in ((S(2), 1, "40ff7098"), (S(3), 1, "6f039913"), (S(4), 2, "b5f9e9fb")):
        ok("ch33 ex01 n2 record %s prefix" % slot, hashlib.sha256(record(slot, "ok", attempt, 0, 31, 158, C)).hexdigest()[:8], prefix)
    data = record(S(4), "failed", 1, 2, alert="CONFIG")
    ok("ch33 ex02 starter record 0400", (len(data), hashlib.sha256(data).hexdigest()),
       (173, "f28b8c17c6f0066bd902f2ca8b0f17d2bad3875a60c7510801a2145d69c126b6"))
    cfg = "CONFIG ERROR: shuffle_partitions: expected a positive integer, got '0'"
    starter = [(S(2), "ok", 1, 96, 472, B), (S(3), "ok", 1, 96, 472, B), (S(4), "failed", 1, None, None, None)]
    starter_rows = starter + [("2026-04-08T05:00:00Z", "missed", 0, None, None, None)]
    size, sha = report("test", starter_rows, [(S(4), "CONFIG", cfg), (S(4), "LOCKED", "another run holds the lock"),
                                              (S(5), "LOCKED", "another run holds the lock")])
    ok("ch33 ex02 starter report", (size, sha), (691, "594b0f26aa0928feb5870408480a73bab2963cc457283843997bd6c848798ba3"))


def main(ch):
    {"ch31": ch31, "ch32": ch32, "ch33": ch33}[ch]()
    print("HAND CALCS %s: %d comparisons, %s" % (ch, len(RESULTS), "ALL MATCH" if all(RESULTS) else "DIFFER"))
    return 0 if all(RESULTS) else 1


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("ch31", "ch32", "ch33"):
        raise SystemExit("usage: python tools/s09_hand_calcs.py ch31|ch32|ch33")
    sys.exit(main(sys.argv[1]))
