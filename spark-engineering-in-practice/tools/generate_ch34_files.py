"""Chapter 34 fixture generator: the extracts of chapter Section 34.3, written from the stated rule
(docs/review/B12-CH34-v1-fixtures-and-derivations.md, section 1) under data/healix/ch34/, then checked by data lines,
bytes and SHA-256 (the holdout files too). A mismatch stops the pack (exit 1, report-before-change); expected values are
never regenerated. facilities.csv is Chapter 16's, reused read only (its writer, tools/generate_sessions.py, runs first).
Run from the workspace root:

    python tools/generate_ch34_files.py
"""
import datetime as dt
import hashlib
import os
import sys
from zoneinfo import ZoneInfo
OUT = os.path.join("data", "healix", "ch34")
HDR = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
FACS = ["HX-BLK", "HX-BNE", "HX-CBD", "HX-PAR"]
ZONE = {"HX-BLK": "Australia/Sydney", "HX-CBD": "Australia/Sydney", "HX-PAR": "Australia/Sydney", "HX-BNE": "Australia/Brisbane"}
def utc(fac, day, minutes):
    t = dt.datetime.combine(day, dt.time(minutes // 60, minutes % 60), ZoneInfo(ZONE[fac]))
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
WEEKS = {
 "practice": dict(start=dt.date(2026, 3, 30), per_day=24, id0=0, pat=lambda i: ((i * 7) % 60) + 1,
                  slot=lambda s: 480 + 90 * s, status=lambda i: {2: "rescheduled", 5: "did_not_attend", 8: "did_not_attend", 11: "cancelled"}.get((i + (i - 1) // 4) % 12, "attended"),
                  unknown=("HX-PAR", 6), redeliver=4, stale_j=(0, 1),
                  specials=[("A34-0901", "P34-0102", "HX-BNE", "2026-04-05T14:30:00Z", 7, None, None),
                            ("A34-0902", "P34-0103", "HX-CBD", "2026-03-29T13:30:00Z", 0, "attended", 1),
                            ("A34-0903", "P34-0104", "HX-BNE", "2026-03-31T13:30:00Z", 0, "attended", 2)],
                  bad={2: "A34-9001,P34-0001,HX-GCT,2026-03-31T00:00:00Z,attended,300001,2026-03-31T14:00:00Z",
                       3: "A34-9002,P34-0002,HX-CBD,01/04/2026 10:00,attended,300002,2026-04-01T14:00:00Z",
                       4: "A34-9003,P34-0003,HX-BLK,2026-04-02T01:00:00Z,no_show,300003,2026-04-02T14:00:00Z",
                       5: "A34-9004,P34-0004,HX-BNE,2026-04-03T00:30:00Z,attended,300004",
                       6: ",P34-0005,HX-PAR,2026-04-04T00:00:00Z,attended,300005,2026-04-04T14:00:00Z",
                       7: "A34-9006,P34-0006,HX-CBD,2026-04-05T00:00:00Z,attended,3OOOO6,2026-04-05T14:00:00Z"}),
 "holdout": dict(start=dt.date(2026, 4, 6), per_day=20, id0=1000, pat=lambda i: ((i * 11) % 48) + 201,
                 slot=lambda s: 450 + 105 * s, status=lambda i: {1: "rescheduled", 4: "did_not_attend", 8: "did_not_attend", 7: "cancelled"}.get(i % 9, "attended"),
                 unknown=("HX-BLK", 6), redeliver=3, stale_j=(2,),
                 specials=[("A34-1901", "P34-0301", "HX-CBD", "2026-04-07T13:30:00Z", 0, "attended", 2),
                           ("A34-1902", "P34-0302", "HX-PAR", "2026-04-12T13:45:00Z", 0, "did_not_attend", 7),
                           ("A34-1903", "P34-0303", "HX-BNE", "2026-04-12T14:30:00Z", 6, None, None)],
                 bad={1: "A34-9101,P34-0311,HX-NEW,2026-04-06T00:00:00Z,attended,300101,2026-04-06T14:00:00Z",
                      3: "A34-9102,P34-0312,HX-BLK,2026-04-08T00:00:00Z,noshow,300102,2026-04-08T14:00:00Z",
                      5: "A34-9103,P34-0313,HX-PAR,2026-04-10T00:00:00Z,attended,300103,2026-04-10T14:00:00Z,extra",
                      6: "A34-9104,P34-0314,HX-CBD,2026-04-10 10:00:00,attended,300104,2026-04-11T14:00:00Z"})}
def build(name):
    w = WEEKS[name]; nights = [w["start"] - dt.timedelta(days=1) + dt.timedelta(days=n) for n in range(8)]
    ext = [f"{d.isoformat()}T14:00:00Z" for d in nights]
    new = {n: [] for n in range(8)}
    for i in range(1, 7 * w["per_day"] + 1):
        j, d = (i - 1) % w["per_day"], (i - 1) // w["per_day"]
        fac = FACS[j % 4]; aid = f"A34-{i + w['id0']:04d}"; pid = f"P34-{w['pat'](i):04d}"
        when = utc(fac, w["start"] + dt.timedelta(days=d), w["slot"](j // 4)); st = w["status"](i)
        new[0].append((100000 + i, (aid, pid, fac, when, "booked", 100000 + i), (d, j)))
        if st in ("cancelled", "rescheduled"):
            new[d].append((150000 + i, (aid, pid, fac, when, st, 150000 + i), (d, j)))
        elif (fac, d) != w["unknown"]:
            new[d + 1].append((200000 + i, (aid, pid, fac, when, st, 200000 + i), (d, j)))
    for aid, pid, fac, when, n0, st, n1 in w["specials"]:
        k = int(aid[4:])
        new[n0].append((100000 + k, (aid, pid, fac, when, "booked", 100000 + k), None))
        if st: new[n1].append((200000 + k, (aid, pid, fac, when, st, 200000 + k), None))
    files, prev = {}, None
    for n in range(8):
        rows = sorted(new[n], key=lambda r: (r[0], r[1][0]))
        lines = [",".join(map(str, r[1])) + "," + ext[n] for r in rows]
        data = list(lines)
        if prev is not None: data += prev[:w["redeliver"]]
        if n >= 2:
            for r in sorted(new[0], key=lambda r: r[0]):
                if r[2] and r[1][4] == "booked" and r[2][0] == n - 2 and r[2][1] in w["stale_j"]:
                    data.append(",".join(map(str, r[1])) + "," + ext[n])
        if n in w["bad"]: data.append(w["bad"][n])
        prev = lines
        files[f"extract-{nights[n].isoformat()}.csv"] = HDR + "\n" + "".join(l + "\n" for l in data)
    return files
def write(sub, files):
    os.makedirs(f"{OUT}/{sub}", exist_ok=True)
    for f, t in files.items(): open(f"{OUT}/{sub}/{f}", "w", newline="").write(t)

EXPECT = {
    "practice/extract-2026-03-29.csv": (175, 14296, "ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd"),
    "practice/extract-2026-03-30.csv": (27, 2356, "c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7"),
    "practice/extract-2026-03-31.csv": (34, 2964, "4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"),
    "practice/extract-2026-04-01.csv": (29, 2530, "93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513"),
    "practice/extract-2026-04-02.csv": (33, 2880, "0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4"),
    "practice/extract-2026-04-03.csv": (29, 2513, "5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147"),
    "practice/extract-2026-04-04.csv": (33, 2873, "6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c"),
    "practice/extract-2026-04-05.csv": (22, 1940, "608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22"),
    "practice-mutation/extract-2026-04-02.csv": (34, 2969, "32a44215022f286f4a634644b4b016606c24f47c7948d7fa1c817f5311410697"),
    "extract-empty.csv": (0, 100, "9a88c4c80c9d24591d08a52d0b96c4c2553f3f8c65427ea9a00abbf077d770e0"),
    "holdout/extract-2026-04-05.csv": (147, 12028, "e399c6b1848987ad893eda1768335a4203022fe5bafaccc84e37bd884ad7fa72"),
    "holdout/extract-2026-04-06.csv": (23, 2035, "a9689885151d4e7dee541d208cd81c3c9b4288f2d9eb914d504ce70c1e434480"),
    "holdout/extract-2026-04-07.csv": (25, 2216, "b4c5c963046880ec3d4a93179786e4d7d3ac85a9be90378eabe2fcebcdf79de2"),
    "holdout/extract-2026-04-08.csv": (26, 2292, "9ae0b280574bf965f1638ff86bb938662c76aecf1612d75a2ff82c767f543575"),
    "holdout/extract-2026-04-09.csv": (24, 2136, "ccfe94629d48b3771fbffe866e54c8253901f34e3d9fc237ac1e073c04fdad12"),
    "holdout/extract-2026-04-10.csv": (24, 2135, "e2e8deb2a07887790f0724877652e190c888756bb592136eafdcd11f415b296b"),
    "holdout/extract-2026-04-11.csv": (26, 2290, "f9ff73524d186cba74dd00c3823a952c5b03fec0cb9958e96cc4d04d90f1506c"),
    "holdout/extract-2026-04-12.csv": (17, 1535, "786e861fe0290c08e80967cef9d9c4b0bb928d2a501bb3e3727f13e7d3ad3f88"),
}


def main():
    """Write the extracts from the rule, then check every file's data lines, bytes and SHA-256 (exit 1 on any mismatch)."""
    P = build("practice")
    write("practice", P)
    write("holdout", build("holdout"))
    # mutation: night 4's file plus one line that re-sends night 3's first outcome version with a different status
    m = P["extract-2026-04-02.csv"]
    o = next(l for l in P["extract-2026-04-01.csv"].split("\n")[1:] if l.split(",")[5].startswith("2"))
    f = o.split(",")
    f[4] = "did_not_attend" if f[4] == "attended" else "attended"
    f[6] = "2026-04-02T14:00:00Z"
    write("practice-mutation", {"extract-2026-04-02.csv": m + ",".join(f) + "\n"})
    write("empty", {"extract-empty.csv": HDR + "\n"})
    os.replace(os.path.join(OUT, "empty", "extract-empty.csv"), os.path.join(OUT, "extract-empty.csv"))
    os.rmdir(os.path.join(OUT, "empty"))
    bad = 0
    for rel, (lines, size, sha) in sorted(EXPECT.items()):
        b = open(os.path.join(OUT, rel), "rb").read()
        got = (b.count(b"\n") - 1, len(b), hashlib.sha256(b).hexdigest())
        ok = got == (lines, size, sha)
        bad += not ok
        print("%-45s lines=%d bytes=%d sha256=%s %s" % (rel, got[0], got[1], got[2], "MATCH" if ok else "MISMATCH expected %r" % ((lines, size, sha),)))
    print("FIXTURES %d files, %d mismatches" % (len(EXPECT), bad))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
