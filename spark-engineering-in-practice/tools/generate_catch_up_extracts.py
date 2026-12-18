"""Write Chapter 21's three new files by the rule of Section 21.3 and check them (Chapter 20's five files first).

Reads data/healix/ch20/ read-only (written by tools/generate_appointment_changes.py), checks the five Chapter 20
files the chapter lists, then writes data/healix/ch21/delta-2026-03-09.csv, delta-2026-03-09-mutation.csv and
delta-2026-03-09-resend.csv (UTF-8, "\\n" line endings, a final "\\n", no BOM) and checks each file's records,
bytes and SHA-256 against the chapter. Exit 0 when all eight match; exit 1 on any difference (stop and report;
the expected values are never regenerated).

current() applies an extract to the generator's own dictionary by Chapter 20's rule; it builds the "current" and
"as it stood after 7 March" copies only, never an expected value.
"""
import hashlib
import os
import sys
from datetime import date, datetime, timedelta

C20 = os.path.join("data", "healix", "ch20")
OUT = os.path.join("data", "healix", "ch21")
HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
FACILITY = {0: "HX-PAR", 1: "HX-BLK", 2: "HX-CBD"}
EXT = "2026-03-09T14:00:00Z"
CH20 = {  # Chapter 20's files this chapter reads (Section 21.3)
    "baseline.csv": (500, 40750, "7f9e6407b27c8ef6d9436b652d3a5dfde10f5b0bd303291a1199e4b884a8bc19"),
    "delta-2026-03-06.csv": (40, 3399, "78b2ad8f9b6cb7a0e263899850eee7ebb9c9e2e10261d68b388f06bfe4ad93ba"),
    "delta-2026-03-07.csv": (40, 3404, "48c2bcd058be90213da2b53e1eb3d54c834ad244f23467c9bd0beee319893d49"),
    "delta-2026-03-08.csv": (40, 3396, "65ef6be0fca4d447dd4812bc6e052ee9ad057bccd5d94a8c38b5129d746f78c0"),
    "delta-empty.csv": (0, 100, "9a88c4c80c9d24591d08a52d0b96c4c2553f3f8c65427ea9a00abbf077d770e0"),
}
EXPECTED = {
    "delta-2026-03-09.csv": (37, 3169, "241fd616f4b0c0b3af3d24bae50eca00d41f549b02fc8bff385698f4c5ef4447"),
    "delta-2026-03-09-mutation.csv": (37, 3169, "683cd208a8e7f5a9c896a40e1ba2e9dea414cc2c366c53adc77f9c6df1e4dee8"),
    "delta-2026-03-09-resend.csv": (20, 1780, "2e3224b04a1bf00192ea3d93d296f557737534d67c50c98475af6b588a34ff78"),
}


def z(t):
    return t.strftime("%Y-%m-%dT%H:%M:00Z")


def parse(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:00Z")


def aid(n):
    return "A20-%04d" % n


def facts(data):
    return (data.count(b"\n") - 1, len(data), hashlib.sha256(data).hexdigest())


def load(name):
    with open(os.path.join(C20, name), encoding="utf-8") as fh:
        return [ln.split(",") for ln in fh.read().split("\n")[1:-1]]


def current(state, rows):
    for r in rows:
        c = state.get(r[0])
        if c is None or int(r[5]) > int(c[5]):
            state[r[0]] = r
    return state


def blob(rows):
    return (HEADER + "\n" + "".join(",".join(r) + "\n" for r in rows)).encode("utf-8")


def catch_up(state, hist, as07):
    rows = []
    # 1. new bookings n = 576..585, scheduled from 2026-03-16; A20-0576 twice; a second change for j = 1, 2
    for j in range(1, 11):
        n = 575 + j
        first = datetime(2026, 3, 16) + timedelta(days=(n - 1) % 5, hours=8 + n % 9, minutes=15 * (n % 4))
        r = [aid(n), "P20-%04d" % ((7 * n) % 300 + 1), FACILITY[n % 3], z(first), "booked", str(500000 + j), EXT]
        rows.append(r)
        if j == 1:
            rows.append(list(r))
        if j in (1, 2):
            s = list(r)
            s[5] = str(500200 + j)
            if j == 1:
                s[4] = "cancelled"
            else:
                s[4] = "rescheduled"
                s[3] = z(parse(r[3]) + timedelta(days=7))
            rows.append(s)
    # 2. late attendance: fifteen baseline bookings on 3-6 March (UTC date), never changed since the baseline
    changed = {x[0] for b in hist for x in hist[b]}

    def eligible(n):
        r = state[aid(n)]
        return (r[4] == "booked" and r[5] == str(100000 + n) and date(2026, 3, 3) <= parse(r[3]).date()
                <= date(2026, 3, 6) and aid(n) not in changed)
    used, late = set(), []
    for k in range(1, 16):
        n = ((53 * k + 11) % 500) + 1
        while not eligible(n) or n in used:
            n = n % 500 + 1
        used.add(n)
        late.append(aid(n))
        cur = list(state[aid(n)])
        if k in (1, 2):
            a = list(cur)
            a[4], a[5], a[6] = "did_not_attend", str(500100 + k), EXT
            b = list(cur)
            b[4], b[5], b[6] = "attended", str(500300 + k), EXT
            rows += [a, b]
        else:
            cur[4], cur[5], cur[6] = ("did_not_attend" if k % 4 == 0 else "attended"), str(500100 + k), EXT
            rows.append(cur)
    # 3. out of order: the five bookings changed first on 8 March (400101..400105), as they stood after 7 March
    eighth = sorted((r for r in hist["2026-03-08"] if 400101 <= int(r[5]) <= 400105), key=lambda r: int(r[5]))
    stale = []
    for k, r in enumerate(eighth, start=1):
        old = list(as07[r[0]])
        old[5], old[6] = str(300900 + k), EXT
        rows.append(old)
        stale.append(r[0])
    # 4. sent again: exact copies of the current version
    rows += [list(state[k]) for k in ("A20-0001", "A20-0575")]
    rows.sort(key=lambda r: (r[0], int(r[5])))
    return rows, late, stale


def main():
    bad = 0
    for name, want in CH20.items():
        with open(os.path.join(C20, name), "rb") as fh:
            got = facts(fh.read())
        ok = got == want
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s" % (("MATCH" if ok else "MISMATCH", os.path.join(C20, name)) + got))
    if bad:
        print("CHAPTER 20 FILES DIFFER: %d of 5 (stop and report)" % bad)
        return 1
    state = {r[0]: r for r in load("baseline.csv")}
    hist = {}
    as07 = None
    for b in ("2026-03-06", "2026-03-07", "2026-03-08"):
        hist[b] = load("delta-%s.csv" % b)
        current(state, hist[b])
        if b == "2026-03-07":
            as07 = dict(state)
    rows, late, stale = catch_up(state, hist, as07)
    mutation = [list(r) for r in rows]
    for r in mutation:
        if r[0] == "A20-0577" and r[5] == "500202":
            r[5] = "500002"  # the second change carries the first change's number
    mutation.sort(key=lambda r: (r[0], int(r[5])))
    after9 = current(dict(state), rows)
    resend = []
    for k in range(1, 21):
        r = list(after9[aid(20 * k + 1)])
        r[4], r[5], r[6] = "cancelled", str(600000 + k), "2026-03-09T15:00:00Z"
        resend.append(r)
    files = {"delta-2026-03-09.csv": blob(rows), "delta-2026-03-09-mutation.csv": blob(mutation),
             "delta-2026-03-09-resend.csv": blob(sorted(resend))}
    os.makedirs(OUT, exist_ok=True)
    for name, want in EXPECTED.items():
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(files[name])
        got = facts(files[name])
        ok = got == want
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s" % (("MATCH" if ok else "MISMATCH", path) + got))
        if not ok:
            print("  expected records=%d bytes=%d sha256=%s" % want)
    print("late attendance: %s" % ", ".join(late))
    print("out of order: %s" % ", ".join(stale))
    print("FIXTURES OK (5 + 3 files)" if not bad else "FIXTURES DIFFER: %d (stop and report)" % bad)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
