"""Chapter 29 generator: the eight data/healix/ch29 files by Section 29.3's rules (no random numbers).

One evening, 7 April 2026 (Sydney UTC + 10:00). File f (1 ... 6) closes at 08:00 + f hours UTC: 60 on-time events,
one a minute, in its own hour; files 3-5 hold four late-within events of the previous hour (minutes 5, 20, 35, 50
and 30 seconds), file 6 three; five beyond-watermark events (file 4: 07:30:30, 07:45:30; file 5: 08:10:30,
08:40:30; file 6: 09:25:30). The 380 distinct events are numbered by file, then event time (E29-<i>, four digits;
appointment A29-((i - 1) mod 150 + 1); clinic by i mod 3; status by i mod 10). Files 2-6 redeliver the minute
14, 29, 44, 59 events of the file before with the repeating file's emitted_at_utc. Lines sorted by event time, then
event_id. The mutation file is events-04.json with the redelivery of E29-0154 (line 6) saying cancelled. Each file's
lines, bytes and SHA-256 are checked against Section 29.3; a mismatch exits 1 (report-before-change).
    python tools/generate_ch29_files.py
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta

D = os.path.join("data", "healix", "ch29")
EXPECTED = {
    "events-01.json": (60, 12186, "285aab84df0b32150afb9e24cae4fc3876d72907f80502430b96bed662168cd6"),
    "events-02.json": (64, 13000, "d3175db267df90922e556e363c5db19181d934da715daa164fa3843a71883dbc"),
    "events-03.json": (68, 13815, "b5ce6833328452bbbd4f67804a731cc0283adbb206f621c198ff799b77e8aa4c"),
    "events-04.json": (70, 14222, "80b0a8a1a241cb5896f72d775279a0c427308f25d8835328764b8408e18af125"),
    "events-05.json": (70, 14222, "b5fe3de7c8750d00e83576fb157d8667cb27cf32f2d4839c485c1076df86ea08"),
    "events-06.json": (68, 13803, "388eec1d4b2a2cc09d3be5e11011072807576bb0293023ab3b2c7f480ff29955"),
    "events-04-mutation.json": (70, 14217, "15758d55bcf4500c91dbd897ed885dd1311c27e6469b4e8959cfd0a76e8b3996"),
    "events-empty.json": (0, 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
}
STATUS = ["attended", "attended", "attended", "cancelled", "did_not_attend", "rescheduled", "attended", "attended",
          "cancelled", "attended"]
FAC = {0: "HX-BLK", 1: "HX-CBD", 2: "HX-PAR"}
BEYOND = {4: ["07:30:30", "07:45:30"], 5: ["08:10:30", "08:40:30"], 6: ["09:25:30"]}


def z(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def build():
    d0 = datetime(2026, 4, 7, 8, 0, 0)
    h, m, s30 = timedelta(hours=1), timedelta(minutes=1), timedelta(seconds=30)
    files = {f: [] for f in range(1, 7)}
    for f in range(1, 7):
        for k in range(60):
            files[f].append((d0 + (f - 1) * h + k * m, "on_time"))
        if f >= 3:
            for mm in ([5, 20, 35, 50] if f < 6 else [5, 20, 35]):
                files[f].append((d0 + (f - 2) * h + mm * m + s30, "late_within"))
    for f, ts in BEYOND.items():
        for s in ts:
            files[f].append((datetime.fromisoformat("2026-04-07T" + s), "beyond"))
    recs, i, out = {}, 0, {f: [] for f in range(1, 7)}
    for f in range(1, 7):
        emitted = d0 + f * h
        for t, kind in sorted(files[f]):
            i += 1
            r = {"event_id": "E29-%04d" % i, "appointment_id": "A29-%04d" % ((i - 1) % 150 + 1),
                 "facility_code": FAC[i % 3], "status": STATUS[i % 10], "event_time_utc": z(t),
                 "source_sequence": 290000 + i, "emitted_at_utc": z(emitted)}
            recs[i] = (f, kind, r)
            out[f].append(r)
    for f in range(2, 7):
        for mm in (14, 29, 44, 59):
            t = z(d0 + (f - 2) * h + mm * m)
            orig = next(r for (g, kind, r) in recs.values() if g == f - 1 and kind == "on_time"
                        and r["event_time_utc"] == t)
            c = dict(orig)
            c["emitted_at_utc"] = z(d0 + f * h)
            out[f].append(c)
    rows = {f: sorted(out[f], key=lambda r: (r["event_time_utc"], r["event_id"])) for f in out}
    mut = [dict(r) for r in rows[4]]
    t29 = z(d0 + 2 * h + 29 * m)
    idx = [n for n, r in enumerate(mut) if r["event_time_utc"] == t29 and r["emitted_at_utc"] == z(d0 + 4 * h)]
    assert len(idx) == 1
    mut[idx[0]]["status"] = "cancelled" if mut[idx[0]]["status"] != "cancelled" else "attended"
    return rows, mut


def text(rows):
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)


def write(name, body):
    os.makedirs(D, exist_ok=True)
    with open(os.path.join(D, name), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(body)


def main():
    rows, mut = build()
    for f in range(1, 7):
        write("events-%02d.json" % f, text(rows[f]))
    write("events-04-mutation.json", text(mut))
    write("events-empty.json", "")
    ok = True
    for name, want in EXPECTED.items():
        with open(os.path.join(D, name), "rb") as fh:
            data = fh.read()
        got = (data.count(b"\n"), len(data), hashlib.sha256(data).hexdigest())
        print("%s %s lines=%d bytes=%d sha256=%s" % ("OK      " if got == want else "MISMATCH", os.path.join(D, name), *got))
        if got != want:
            print("    expected lines=%d bytes=%d sha256=%s" % want)
            ok = False
    print("FIXTURE OK" if ok else "FIXTURE MISMATCH (report-before-change; nothing changed)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
