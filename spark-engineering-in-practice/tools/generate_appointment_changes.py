"""Write Chapter 20's six files by the rule of Section 20.3 and check them.

Writes data/healix/ch20/baseline.csv, delta-2026-03-06.csv, delta-2026-03-07.csv, delta-2026-03-08.csv,
delta-2026-03-07-mutation.csv and delta-empty.csv (UTF-8, "\\n" line endings, a final "\\n", no BOM, no quoted
field, no empty field), then checks each file's records, bytes and SHA-256 against the chapter. Exit 0 when all
six match; exit 1 on any difference (stop and report; the expected values are never regenerated).

The function current() applies an extract to the generator's own dictionary by the rule of Section 20.5.4; it is
used only to build each extract's "current version" copies, never as a derivation of an expected value.
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta

OUT = os.path.join("data", "healix", "ch20")
HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
FACILITY = {0: "HX-PAR", 1: "HX-BLK", 2: "HX-CBD"}
CYCLE = ("attended", "cancelled", "did_not_attend", "rescheduled")
EXPECTED = {  # file -> (records, bytes, sha256), chapter Section 20.3
    "baseline.csv": (500, 40750, "7f9e6407b27c8ef6d9436b652d3a5dfde10f5b0bd303291a1199e4b884a8bc19"),
    "delta-2026-03-06.csv": (40, 3399, "78b2ad8f9b6cb7a0e263899850eee7ebb9c9e2e10261d68b388f06bfe4ad93ba"),
    "delta-2026-03-07.csv": (40, 3404, "48c2bcd058be90213da2b53e1eb3d54c834ad244f23467c9bd0beee319893d49"),
    "delta-2026-03-08.csv": (40, 3396, "65ef6be0fca4d447dd4812bc6e052ee9ad057bccd5d94a8c38b5129d746f78c0"),
    "delta-2026-03-07-mutation.csv": (40, 3398, "97529933c5d87df4e733b20d30975ed2f7533e7fc1416fa312ab15dcce5af550"),
    "delta-empty.csv": (0, 100, "9a88c4c80c9d24591d08a52d0b96c4c2553f3f8c65427ea9a00abbf077d770e0"),
}


def z(t):
    return t.strftime("%Y-%m-%dT%H:%M:00Z")


def scheduled(n):
    first = datetime(2026, 3, 2) if n <= 500 else datetime(2026, 3, 9)  # new bookings are in the following week
    return first + timedelta(days=(n - 1) % 5, hours=8 + n % 9, minutes=15 * (n % 4))


def extracted(d):
    return datetime(2026, 3, 5, 14) + timedelta(days=d)


def aid(n):
    return "A20-%04d" % n


def base_row(n, status, seq, d):
    return [aid(n), "P20-%04d" % ((7 * n) % 300 + 1), FACILITY[n % 3], z(scheduled(n)), status, str(seq),
            z(extracted(d))]


def baseline():
    return [base_row(n, "cancelled" if n % 10 == 0 else "booked", 100000 + n, 0) for n in range(1, 501)]


def changed_ids(d):
    ids = [((37 * d + 41 * k) % 500) + 1 for k in range(1, 11)]
    if d == 1:
        ids += [((37 * d + 41 * k) % 500) + 1 for k in (11, 12)]
    else:  # the first two records that the previous extract inserted
        ids += [500 + 25 * (d - 2) + 1, 500 + 25 * (d - 2) + 2]
    return ids


def sent_again_ids(d):
    return [3, 6, 9] if d == 1 else [500 + 25 * (d - 2) + 3, changed_ids(d - 1)[0], changed_ids(d - 1)[1]]


def current(state, rows):
    for r in rows:
        c = state.get(r[0])
        if c is None or int(r[5]) > int(c[5]):
            state[r[0]] = r
    return state


def extract(d, state):
    rows = [base_row(500 + 25 * (d - 1) + j, "booked", 100000 * (d + 1) + j, d) for j in range(1, 26)]
    for k, n in enumerate(changed_ids(d), start=1):
        cur = list(state[aid(n)])
        past = datetime.strptime(cur[3], "%Y-%m-%dT%H:%M:00Z") < extracted(d)
        cycle = CYCLE if past else ("cancelled", "rescheduled")
        new = cycle[(k + d) % len(cycle)]
        if new == cur[4]:
            new = cycle[(k + d + 1) % len(cycle)]
        cur[4] = new
        if new == "rescheduled":
            cur[3] = z(datetime.strptime(cur[3], "%Y-%m-%dT%H:%M:00Z") + timedelta(days=7))
        cur[5] = str(100000 * (d + 1) + 100 + k)
        cur[6] = z(extracted(d))
        rows.append(cur)
    rows += [list(state[aid(n)]) for n in sent_again_ids(d)]
    ids = [r[0] for r in rows]
    if not len(ids) == len(set(ids)) == 40:
        raise SystemExit("extract %d: %d distinct of %d" % (d, len(set(ids)), len(ids)))
    return sorted(rows)


def blob(rows):
    return (HEADER + "\n" + "".join(",".join(r) + "\n" for r in rows)).encode("utf-8")


def main():
    os.makedirs(OUT, exist_ok=True)
    files = {}
    base = baseline()
    files["baseline.csv"] = blob(base)
    state = {r[0]: r for r in base}
    extracts = {}
    for d in (1, 2, 3):
        extracts[d] = extract(d, state)
        files["delta-2026-03-%02d.csv" % (5 + d)] = blob(extracts[d])
        current(state, extracts[d])
    target = aid(changed_ids(1)[0])  # A20-0079: sent again on 7 March, now with another status and the same sequence
    mutation = [list(r) for r in extracts[2]]
    for r in mutation:
        if r[0] == target:
            r[4] = "attended" if r[4] != "attended" else "cancelled"
    files["delta-2026-03-07-mutation.csv"] = blob(mutation)
    files["delta-empty.csv"] = blob([])
    bad = 0
    for name in EXPECTED:
        data = files[name]
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(data)
        got = (data.count(b"\n") - 1, len(data), hashlib.sha256(data).hexdigest())
        ok = got == EXPECTED[name]
        bad += not ok
        print("%s %s records=%d bytes=%d sha256=%s" % (("MATCH" if ok else "MISMATCH", path) + got))
        if not ok:
            print("  expected records=%d bytes=%d sha256=%s" % EXPECTED[name])
    print("mutation target %s" % target)
    print("FIXTURES OK (6 files)" if not bad else "FIXTURES DIFFER: %d of 6 (stop and report)" % bad)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
