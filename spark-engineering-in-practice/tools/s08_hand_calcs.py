"""S08 plain-Python hand calculations (no Spark): the chapters' expected values from the files' bytes.

    python tools/s08_hand_calcs.py ch28|ch29|ch30
Each line prints CALC <name> got=<x> expected=<y> MATCH|DIFFERS; exit 0 only when every line matches.
The expected values are copied from the chapter masters (Sections 28.3, 29.3, 30.3), as held in the verified
listings' S1 constants (the listings are imported for their constants only; no Spark is started). The stream is
simulated batch by batch: one file per batch; a batch's watermark is the newest event time of the earlier batches
minus the delay (the zero instant for batch 0); a row older than the watermark is dropped; the first delivery of an
event_id is kept (Chapters 29-30); hours are window starts in Sydney time (UTC + 10:00 on 7-8 April 2026).
"""
import importlib.util
import json
import os
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone

RESULTS = []


def calc(name, got, expected):
    ok = got == expected
    RESULTS.append(ok)
    print("CALC %-44s got=%s expected=%s %s" % (name, got, expected, "MATCH" if ok else "DIFFERS"))


def listing(rel, name):
    spec = importlib.util.spec_from_file_location(name, rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # module level only: constants and functions, no main()
    return mod


def read(path):
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def ch28():
    app = listing(os.path.join("labs", "ch28", "healix_stream.py"), "ch28_listing")
    run1, run2 = app.RUNS["normal"]
    latest = {}
    seen = []
    for run_no, files in ((1, run1), (2, run2)):
        for p in files:
            rows = read(p)
            calc("ch28 %s lines" % os.path.basename(p), len(rows), app.LINES_PER_FILE["normal"])
            seen.extend(rows)
            for r in rows:
                key = (r["event_time_utc"], r["source_sequence"])
                if r["appointment_id"] not in latest or key > latest[r["appointment_id"]][0]:
                    latest[r["appointment_id"]] = (key, r["status"], r["facility_code"])
        counts = sorted(Counter((v[2], v[1]) for v in latest.values()).items())
        table = [(c, s, n) for (c, s), n in counts]
        want = [tuple(x) for x in app.EXPECTED_COUNTS["normal"][run_no - 1]]
        calc("ch28 counts after run %d" % run_no, table, sorted(want))
        calc("ch28 landing after run %d (rows, ids, seq_sum)" % run_no,
             (len(seen), len(set(r["event_id"] for r in seen)), sum(r["source_sequence"] for r in seen)),
             app.EXPECTED_LANDING["normal"][run_no - 1])
        calc("ch28 current rows after run %d" % run_no, len(latest), app.EXPECTED_CURRENT_ROWS["normal"][run_no - 1])


def stream(files, delay_hours):
    """Simulate H: per batch (input, watermark, dropped, update rows); the hourly table; the recompute."""
    syd = timedelta(hours=10)
    newest, first, counts, batches = None, set(), Counter(), []
    zero = datetime(1970, 1, 1, tzinfo=timezone.utc)
    for p in files:
        rows = read(p)
        wm = zero if newest is None else newest - timedelta(hours=delay_hours)
        dropped, touched = 0, set()
        for r in rows:
            t = ts(r["event_time_utc"])
            if t < wm:
                dropped += 1
                continue
            if r["event_id"] in first:
                continue
            first.add(r["event_id"])
            hour = (t.replace(minute=0, second=0) + syd).strftime("%Y-%m-%d %H:00")
            key = (hour, r["facility_code"], r["status"])
            counts[key] += 1
            touched.add(key)
        mx = max(ts(r["event_time_utc"]) for r in rows)
        newest = mx if newest is None else max(newest, mx)
        batches.append((len(rows), wm.strftime("%Y-%m-%dT%H:%M:%S.000Z"), dropped, len(touched)))
    table = sorted((h, c, s, n) for (h, c, s), n in counts.items())
    allrows = [r for p in files for r in read(p)]
    firsts = {}
    for r in sorted(allrows, key=lambda r: (r["emitted_at_utc"], r["source_sequence"])):
        firsts.setdefault(r["event_id"], r)
    rec = Counter(((ts(r["event_time_utc"]).replace(minute=0, second=0) + syd).strftime("%Y-%m-%d %H:00"),
                   r["facility_code"], r["status"]) for r in firsts.values())
    return batches, table, (len(allrows), len(firsts), len(rec), sum(rec.values())), rec


def report(rec, table):
    live = {(h, c, s): n for h, c, s, n in table}
    rows = sorted((h, c, s, n, live.get((h, c, s), 0), n - live.get((h, c, s), 0)) for (h, c, s), n in rec.items()
                  if n != live.get((h, c, s), 0))
    return rows


def ch29():
    app = listing(os.path.join("labs", "ch29", "healix_late.py"), "ch29_listing")
    batches, table, recompute, rec = stream(app.OUTBOX["normal"], 2)
    calc("ch29 inputs", [b[0] for b in batches], app.EXPECTED_R1[1])
    calc("ch29 watermarks", [b[1] for b in batches], app.EXPECTED_R1[2])
    calc("ch29 dropped", [b[2] for b in batches], app.EXPECTED_R1[3])
    calc("ch29 update rows", [b[3] for b in batches], app.EXPECTED_R2[1])
    calc("ch29 hourly table", table, sorted(app.EXPECTED_HOURLY["normal"]))
    calc("ch29 hourly rows and total", (len(table), sum(r[3] for r in table)), (72, 375))
    calc("ch29 batch recompute", recompute, app.EXPECTED_RECOMPUTE["normal"])
    calc("ch29 late drop report", report(rec, table), sorted(app.EXPECTED_REPORT["normal"]))


def ch30():
    app = listing(os.path.join("labs", "ch30", "healix_recovery.py"), "ch30_listing")
    files = app.RUN1["normal"] + app.RUN2["normal"]
    batches, table, recompute, rec = stream(files, 2)
    calc("ch30 inputs", [b[0] for b in batches], [b[1] for b in app.BATCHES])
    calc("ch30 watermarks", [b[1] for b in batches], [b[2] for b in app.BATCHES])
    calc("ch30 dropped", [b[2] for b in batches], [b[3] for b in app.BATCHES])
    calc("ch30 update rows", [b[3] for b in batches], [b[4] for b in app.BATCHES])
    calc("ch30 hourly table", table, sorted(app.EXPECTED_HOURLY["normal"]))
    calc("ch30 hourly rows and total", (len(table), sum(r[3] for r in table)), (94, 463))
    tot = Counter()
    for _h, c, _s, n in table:
        tot[c] += n
    calc("ch30 per clinic", sorted(tot.items()), [("HX-BLK", 154), ("HX-CBD", 156), ("HX-PAR", 153)])
    calc("ch30 batch recompute", recompute, app.EXPECTED_RECOMPUTE["normal"])
    calc("ch30 late drop report", report(rec, table), sorted(app.EXPECTED_REPORT["normal"]))
    calc("ch30 offsets/6 watermark ms", int(datetime(2026, 4, 7, 11, 59, tzinfo=timezone.utc).timestamp() * 1000),
         1775563140000)


def main(argv):
    table = {"ch28": ch28, "ch29": ch29, "ch30": ch30}
    if len(argv) != 1 or argv[0] not in table:
        sys.stderr.write("usage: s08_hand_calcs.py ch28|ch29|ch30\n")
        return 2
    table[argv[0]]()
    print("HAND CALCS %s: %d lines, %s" % (argv[0], len(RESULTS), "ALL MATCH" if all(RESULTS) else "DIFFER"))
    return 0 if all(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
