"""Chapter 26 generator: the 31 data/healix/ch26 files by Section 26.3's rules (no random numbers).

The 30 daily extracts daily/appointments-2026-04-<dd>.csv (day d has 36 + 3 * ((5 * d) mod 7) records; records
numbered n = 1 ... 1356 across the month) and appointments-2026-04-17-mutation.csv (the 17 April file with the
facility_code of its fifth record, A26-0731, emptied). Each file's records, bytes and SHA-256, and the list digest
of the 30 daily files, are checked against Section 26.3 and B10-CH26-v1-fixtures-and-derivations.md; a mismatch
exits 1 (report-before-change).
    python tools/generate_ch26_files.py
"""
import hashlib
import os
import sys
from datetime import datetime, timedelta, timezone

D = os.path.join("data", "healix", "ch26")
DAILY = os.path.join(D, "daily")
MUTATION = os.path.join(D, "appointments-2026-04-17-mutation.csv")
HEADER = "appointment_id,patient_id,facility_code,scheduled_start_utc,status,source_sequence,extracted_at_utc"
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
# (records, bytes, sha256) per day, from the fixtures document (Section 1).
EXPECTED_DAILY = {
    1: (51, 4337, "4d6baa7f7873c5479cdc8a4e8c309ff249727587d9f19dcccabda7c8be87bdc6"),
    2: (45, 3833, "418c380460767f6dc1e5662e4df71d4e7fe3e87d3beb2e4e04a5e09ad66f486b"),
    3: (39, 3347, "1e75d7aee715fffaee072c98644119e6f982279915afc84db2d85bb029f22139"),
    4: (54, 4581, "9739e840906e4ab9a56130cb19e7334efdfcbfec3371fa34887b1867cd8a8a89"),
    5: (48, 4082, "668c362201f96615855c24ecd50c13799a24337cf05fc08be20cf0e88262b598"),
    6: (42, 3590, "b893b3fcadb18ec06c02273a222ac8838aeda44a509b8c663fc9cba717aac482"),
    7: (36, 3091, "7685e471a98c6556b77d986b364db1ac37f6397896c3f4a7f2f8f20946fc23cc"),
    8: (51, 4338, "22744ffaec5d9a8f658f7ab89086c95959fb41cc47521d8fa673491e53c29071"),
    9: (45, 3833, "e524ccbc6c72ace27fdb0c400e3dc24162065755803f5669c80013fe4f977289"),
    10: (39, 3343, "47f20e80d2cf266c44112dae4d84ea21cf71256cc46de927ccdeff6bcbcb8c91"),
    11: (54, 4584, "1291a550b8e80a0d16f5d7a635e51a6149318d46581b0cf46ab4d070f768488d"),
    12: (48, 4080, "17c25b20765d8170dd375e2f2d3845a57db32a5d792316745227c333416857ed"),
    13: (42, 3590, "00f2e3d2590deda0b2b6b2f63129e5ebc727fa4d5c097c8531d49d0eb0df9e99"),
    14: (36, 3094, "accf43fac60383e81a7113f145a8a601021302392a82e2dc9be6e445e5d60ab3"),
    15: (51, 4337, "7da61a170ef5410e840717b5c11d77f1b54c03b19613dffe721506fc0a095d97"),
    16: (45, 3831, "f2ea5f9ca40440abaef7d541d5dd9c75fe5d8b001508a7f963757dd335dbf9b2"),
    17: (39, 3343, "b4c26d2e6219acf1023c8983156ec83ccae0cb20f815c4afaf73334d8c42bb7e"),
    18: (54, 4587, "182baa94eb2a31b2d793aeb6658cae4f7499b5c0a942fce1bd035a1337b05224"),
    19: (48, 4076, "b3c3c3e292a7ded7ed976f87038522cccc1e2abf41ece4ed0d5e2d3255553e33"),
    20: (42, 3593, "3bd001fdd763ad60ea99c96da8b6c2b3fdcf7ad8173bc48964d242868e9113db"),
    21: (36, 3091, "d530cc7a57fdeb474ea46a82c64bf53e1b3a1c709633dea8b02bcda205461747"),
    22: (51, 4341, "771af972485a1f90794704654c7610c2cae25eea3dc5aa76ee62ffedfe60c035"),
    23: (45, 3833, "49ebbdb1a039a2d770b7f3875934b64b6cf00bf38bb2173111ac335a0948dc64"),
    24: (39, 3341, "bd319995c182690365d21ca50be2ac1a9bd054ebc67c82f97caa5f28bf0625fd"),
    25: (54, 4590, "6d4243eeb65042f0024b6a1a1acfeb37f72838365c826988df0dc38bee6d8580"),
    26: (48, 4076, "305511573fad9a77e39da33d0988d8e738bd870302edfd5f6513f7301d127f94"),
    27: (42, 3593, "51745bdeb446f68733dce5406d7c6fdb37f1f44280a61ba1f10c7f2c4fc9f6ac"),
    28: (36, 3091, "fe5032fd06b7a1c6aa30cb106f11a9fc744788a01755f8650ef4385129b2ce03"),
    29: (51, 4329, "51bac0e07719e1cfd53b7b40d9be498951bccaf1f412cc3b62fbd07b97351e74"),
    30: (45, 3842, "a6007bd57b1f3a33a4b6cfc2e5c22688deb2346414f9261bab246fc8836b03d0"),
}
EXPECTED_MUTATION = (39, 3337, "edcfee3ef25dd82791f35b44685bd1fedca3c547ddaaf249f8df4dbd54b90e26")
LIST_DIGEST = "0542571cda2837012cf1c6a605c2606704f8bb5130f97ad9f118ed5aa0639eec"
TOTAL_RECORDS, TOTAL_BYTES = 1356, 115617


def status(n):
    if n % 11 == 0:
        return "cancelled"
    if n % 7 == 0:
        return "did_not_attend"
    if n % 13 == 0:
        return "rescheduled"
    return "attended"


def daily_records():
    """{day: [record fields]} by the rule of Section 26.3."""
    out, n = {}, 0
    for d in range(1, 31):
        m = 36 + 3 * ((5 * d) % 7)
        day0 = datetime(2026, 4, d, 7, 0, tzinfo=timezone.utc)
        rows = []
        for i in range(m):
            n += 1
            start = (day0 + timedelta(minutes=15 * i)).strftime("%Y-%m-%dT%H:%M:%SZ")
            extracted = (day0 + timedelta(days=1)).strftime("%Y-%m-%dT02:00:00Z")
            rows.append(["A26-%04d" % n, "P26-%03d" % ((7 * n) % 300 + 1), CLINICS[n % 3], start, status(n),
                         str(260000 + n), extracted])
        out[d] = rows
    return out


def text_of(rows):
    return HEADER + "\n" + "".join(",".join(r) + "\n" for r in rows)


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def check(path, want):
    with open(path, "rb") as fh:
        data = fh.read()
    got = (data.count(b"\n") - 1, len(data), hashlib.sha256(data).hexdigest())
    ok = got == want
    print("%s %s records=%d bytes=%d sha256=%s" % ("OK      " if ok else "MISMATCH", path, got[0], got[1], got[2]))
    if not ok:
        print("    expected records=%d bytes=%d sha256=%s" % want)
    return ok


def main():
    days = daily_records()
    ok = True
    for d, rows in days.items():
        write(os.path.join(DAILY, "appointments-2026-04-%02d.csv" % d), text_of(rows))
    mutated = [list(r) for r in days[17]]
    mutated[4][2] = ""
    write(MUTATION, text_of(mutated))
    digest_lines = ""
    for d in range(1, 31):
        path = os.path.join(DAILY, "appointments-2026-04-%02d.csv" % d)
        ok = check(path, EXPECTED_DAILY[d]) and ok
        digest_lines += "2026-04-%02d %s\n" % (d, sha256(path))
    ok = check(MUTATION, EXPECTED_MUTATION) and ok
    digest = hashlib.sha256(digest_lines.encode("ascii")).hexdigest()
    records = sum(len(r) for r in days.values())
    size = sum(os.path.getsize(os.path.join(DAILY, f)) for f in os.listdir(DAILY))
    print("daily files: 30, records %d, bytes %d, list digest %s" % (records, size, digest))
    if (records, size, digest) != (TOTAL_RECORDS, TOTAL_BYTES, LIST_DIGEST):
        print("MISMATCH daily totals: expected records %d bytes %d digest %s" % (TOTAL_RECORDS, TOTAL_BYTES,
                                                                               LIST_DIGEST))
        ok = False
    print("FIXTURE OK" if ok else "FIXTURE MISMATCH (report-before-change; nothing changed)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
