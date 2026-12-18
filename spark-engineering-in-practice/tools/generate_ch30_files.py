"""Chapter 30 generator: the three new data/healix/ch30 files by Section 30.3's rules (no random numbers).

Chapter 29's seven files in data/healix/ch29/ are read only, never written: their lines, bytes and SHA-256 are
checked first against Section 29.3 (run tools/generate_ch29_files.py before this). File 7 closes at 15:00 UTC and
file 8 at 16:00 UTC (every first delivery carries its file's emitted_at_utc). On time: file 7 one event a minute at
14:00 + k min (k = 0 ... 59); file 8 one every three minutes at 15:00 + 3k min (k = 0 ... 19). Late within: four
events of the previous file's hour at minutes 5, 20, 35, 50 and 30 seconds. Beyond: file 7 10:10:30 and 10:40:30;
file 8 11:10:30 and 11:40:30. The 92 new events are numbered by file, then event time (E30-<i>, four digits;
appointment A30-((i - 1) mod 150 + 1), four digits; source_sequence 300000 + i; clinic by i mod 3; status by i mod 10,
Chapter 29's rule). Each new file redelivers the minute 14, 29, 44, 59 on-time events of the file before (file 7:
Chapter 29's file 6) with the repeating file's emitted_at_utc. Lines sorted by event time, then event_id. The
mutation file is events-08.json with the redelivery of E30-0036 (line 6) saying cancelled. Each file's lines, bytes
and SHA-256 are checked against Section 30.3; a mismatch exits 1 (report-before-change).
    python tools/generate_ch30_files.py
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta

D29 = os.path.join("data", "healix", "ch29")
D = os.path.join("data", "healix", "ch30")
REUSED = {
    "events-01.json": (60, 12186, "285aab84df0b32150afb9e24cae4fc3876d72907f80502430b96bed662168cd6"),
    "events-02.json": (64, 13000, "d3175db267df90922e556e363c5db19181d934da715daa164fa3843a71883dbc"),
    "events-03.json": (68, 13815, "b5ce6833328452bbbd4f67804a731cc0283adbb206f621c198ff799b77e8aa4c"),
    "events-04.json": (70, 14222, "80b0a8a1a241cb5896f72d775279a0c427308f25d8835328764b8408e18af125"),
    "events-05.json": (70, 14222, "b5fe3de7c8750d00e83576fb157d8667cb27cf32f2d4839c485c1076df86ea08"),
    "events-06.json": (68, 13803, "388eec1d4b2a2cc09d3be5e11011072807576bb0293023ab3b2c7f480ff29955"),
    "events-empty.json": (0, 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
}
EXPECTED = {
    "events-07.json": (70, 14222, "90b50e0e5b064f348783eb82baaed212898a2cb215a095e953b90f97dd610084"),
    "events-08.json": (30, 6083, "11931fbf37512cc2f70605ecef52c1cb05f77f94b4e66693666cda45032b0abf"),
    "events-08-mutation.json": (30, 6084, "04c647df25c61b8d7be4085b7eec1edcbe5dd120a90b4acc6059d2f0ca94a62e"),
}
STATUS = ["attended", "attended", "attended", "cancelled", "did_not_attend", "rescheduled", "attended", "attended",
          "cancelled", "attended"]
FAC = {0: "HX-BLK", 1: "HX-CBD", 2: "HX-PAR"}
BEYOND = {7: ["10:10:30", "10:40:30"], 8: ["11:10:30", "11:40:30"]}


def z(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def facts(path):
    with open(path, "rb") as fh:
        data = fh.read()
    return data.count(b"\n"), len(data), hashlib.sha256(data).hexdigest()


def build(file6_rows):
    d0 = datetime(2026, 4, 7, 8, 0, 0)
    h, m, s30 = timedelta(hours=1), timedelta(minutes=1), timedelta(seconds=30)
    plan = {7: [(d0 + 6 * h + k * m, "on_time") for k in range(60)],
            8: [(d0 + 7 * h + 3 * k * m, "on_time") for k in range(20)]}
    for f in (7, 8):
        plan[f] += [(d0 + (f - 2) * h + mm * m + s30, "late_within") for mm in (5, 20, 35, 50)]
        plan[f] += [(datetime.fromisoformat("2026-04-07T" + s), "beyond") for s in BEYOND[f]]
    out, i, first = {7: [], 8: []}, 0, {7: file6_rows, 8: []}
    for f in (7, 8):
        for t, _kind in sorted(plan[f]):
            i += 1
            r = {"event_id": "E30-%04d" % i, "appointment_id": "A30-%04d" % ((i - 1) % 150 + 1),
                 "facility_code": FAC[i % 3], "status": STATUS[i % 10], "event_time_utc": z(t),
                 "source_sequence": 300000 + i, "emitted_at_utc": z(d0 + f * h)}
            out[f].append(r)
    first[8] = list(out[7])
    for f in (7, 8):
        for mm in (14, 29, 44, 59):
            t = z(d0 + (f - 2) * h + mm * m)
            orig = [r for r in first[f] if r["event_time_utc"] == t and r["emitted_at_utc"] == z(d0 + (f - 1) * h)]
            assert len(orig) == 1, (f, mm, len(orig))
            c = dict(orig[0])
            c["emitted_at_utc"] = z(d0 + f * h)
            out[f].append(c)
    rows = {f: sorted(out[f], key=lambda r: (r["event_time_utc"], r["event_id"])) for f in out}
    mut = [dict(r) for r in rows[8]]
    t29 = z(d0 + 6 * h + 29 * m)
    idx = [n for n, r in enumerate(mut) if r["event_time_utc"] == t29 and r["emitted_at_utc"] == z(d0 + 8 * h)]
    assert len(idx) == 1
    mut[idx[0]]["status"] = "cancelled" if mut[idx[0]]["status"] != "cancelled" else "attended"
    return rows, mut, i


def text(rows):
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)


def main():
    ok = True
    for name, want in REUSED.items():
        path = os.path.join(D29, name)
        got = facts(path) if os.path.isfile(path) else (None, None, "missing")
        print("%s %s lines=%s bytes=%s sha256=%s (reused, read only)" % ("OK      " if got == want else "MISMATCH",
                                                                         path, *got))
        ok = ok and got == want
    if not ok:
        print("FIXTURE MISMATCH: Chapter 29's files differ (report-before-change; nothing written)")
        return 1
    with open(os.path.join(D29, "events-06.json"), encoding="utf-8") as fh:
        file6 = [json.loads(line) for line in fh]
    rows, mut, n_new = build(file6)
    os.makedirs(D, exist_ok=True)
    for name, body in (("events-07.json", text(rows[7])), ("events-08.json", text(rows[8])),
                       ("events-08-mutation.json", text(mut))):
        with open(os.path.join(D, name), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(body)
    print("new distinct events %d" % n_new)
    for name, want in EXPECTED.items():
        path = os.path.join(D, name)
        got = facts(path)
        print("%s %s lines=%d bytes=%d sha256=%s" % ("OK      " if got == want else "MISMATCH", path, *got))
        if got != want:
            print("    expected lines=%d bytes=%d sha256=%s" % want)
            ok = False
    print("FIXTURE OK" if ok else "FIXTURE MISMATCH (report-before-change; nothing changed)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
