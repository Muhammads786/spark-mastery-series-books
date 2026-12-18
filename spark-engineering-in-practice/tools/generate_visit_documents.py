"""Chapter 17 fixture generator (chapter Draft v2 Section 17.3; B07-CH17-v1 fixtures section 1).

Writes data/healix/ch17/visit-documents.jsonl, visit-documents-mutation.jsonl and
visit-documents-empty.jsonl (0 bytes) by the generation rule: a pure function of the
document number i, no random numbers. Every document is written compactly, key by key,
so the bytes never depend on a JSON or float formatter (money is written with exactly two
decimals). Every line is parsed back with json.loads; then each file's documents, size and
SHA-256 are checked. A mismatch stops the pack (exit 1, report-before-change); the
expected values are never regenerated. Chapter 18 reuses these files unchanged. Run from
the workspace root:

    python tools/generate_visit_documents.py
"""
import hashlib
import json
import os
import sys
from datetime import date, timedelta

OUT = os.path.join("data", "healix", "ch17")
N = 1500
FACILITY = {1: "HX-BLK", 2: "HX-CBD", 0: "HX-PAR"}  # by i mod 3
POSTCODE = {"HX-BLK": "2148", "HX-CBD": "2000", "HX-PAR": "2150"}
SERVICES = [("CONS-STD", "85.50"), ("CONS-LONG", "142.00"), ("ECG", "48.25"), ("DRESS", "31.75"), ("VACC", "22.40")]
DOC_ORDER = ("visit_id", "facility_code", "visit_date", "status", "patient", "items")
ITEM_ORDER = ("line_no", "service_code", "qty", "unit_fee")
EXPECTED = {  # documents (lines), bytes, SHA-256 (Section 17.3)
    "visit-documents.jsonl": (1508, 473553, "38a8f9c2cde1e84acc91a64dada65322f4085f185b452a2b25e4480cc10af99e"),
    "visit-documents-mutation.jsonl": (1508, 473618,
                                       "7ba84cd25e68fdf957d7d3ca1c2b39b27defc51ccb911dcf6a67c1cd2f58fb59"),
    "visit-documents-empty.jsonl": (0, 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
}
MUTATED = "V17-0778"


def item(k, code, fee, qty, order=ITEM_ORDER, extra=(), fee_mode="number"):
    """One element of items. fee_mode: number, null (explicit null) or absent (no unit_fee key)."""
    values = {"line_no": str(k), "service_code": '"%s"' % code, "qty": str(qty), "unit_fee": fee}
    parts = []
    for key in order:
        if key == "unit_fee":
            if fee_mode == "absent":
                continue
            parts.append('"unit_fee":%s' % ("null" if fee_mode == "null" else fee))
        else:
            parts.append('"%s":%s' % (key, values[key]))
    parts += ['"%s":"%s"' % kv for kv in extra]
    return "{" + ",".join(parts) + "}"


def doc(vid, fac, day, status, pid, items, items_mode="array", order=DOC_ORDER, extra=()):
    """One document. items_mode: array, null (explicit null) or absent (no items key)."""
    values = {"visit_id": '"%s"' % vid, "facility_code": '"%s"' % fac, "visit_date": '"%s"' % day,
              "status": '"%s"' % status,
              "patient": '{"patient_id":"%s","postcode":"%s"}' % (pid, POSTCODE[fac]),
              "items": "[" + ",".join(items) + "]" if items_mode == "array" else "null"}
    parts = ['"%s":%s' % (k, values[k]) for k in order if not (k == "items" and items_mode == "absent")]
    parts += ['"%s":"%s"' % kv for kv in extra]
    return "{" + ",".join(parts) + "}"


def generated_items(i):
    out = []
    for k in range(1, 2 + (i * 3) % 4):
        code, fee = SERVICES[(i + k) % 5]
        out.append(item(k, code, fee, 2 if code == "DRESS" and i % 3 == 0 else 1))
    return out


def facility_day(i):
    return FACILITY[i % 3], (date(2026, 5, 4) + timedelta(days=(i - 1) % 7)).isoformat()


def generated(i):
    fac, day = facility_day(i)
    cancelled = i % 20 == 0
    return doc("V17-%04d" % i, fac, day, "cancelled" if cancelled else "completed", "P17-%04d" % ((i * 7) % 600 + 1),
               [] if cancelled else generated_items(i), extra=[("source", "kiosk")] if i % 50 == 25 else ())


def planted():
    """Documents 1 501-1 508, in this order (Section 17.3 table)."""
    rev = ("unit_fee", "qty", "service_code", "line_no")
    return [
        doc("V17-9001", "HX-CBD", "2026-05-06", "completed", "P17-0901", [], items_mode="null"),
        doc("V17-9002", "HX-PAR", "2026-05-07", "completed", "P17-0902", [], items_mode="absent"),
        doc("V17-9003", "HX-BLK", "2026-05-08", "completed", "P17-0903", []),
        doc("V17-9004", "HX-CBD", "2026-05-09", "cancelled", "P17-0904", [item(1, "CONS-STD", "85.50", 1)]),
        doc("V17-9005", "HX-PAR", "2026-05-05", "completed", "P17-0905",
            [item(1, "CONS-STD", "85.50", 1), item(2, "ECG", "48.25", 1, fee_mode="null")]),
        doc("V17-9006", "HX-BLK", "2026-05-10", "completed", "P17-0906",
            [item(1, "DRESS", "31.75", 1, fee_mode="absent")]),
        doc("V17-9007", "HX-CBD", "2026-05-04", "completed", "P17-0907",
            [item(1, "CONS-LONG", "142.00", 1, order=rev), item(2, "VACC", "22.40", 2, order=rev)],
            order=tuple(reversed(DOC_ORDER)), extra=[("source", "phone")]),
        doc("V17-9008", "HX-BLK", "2026-05-10", "completed", "P17-0908",
            [item(1, "CONS-STD", "85.50", 1, extra=[("modifier", "after-hours")])]),
    ]


def mutate(lines):
    """V17-0778: its line 2 sent twice (a fourth element identical to the second)."""
    i = 778
    out = list(lines)
    assert json.loads(out[i - 1])["visit_id"] == MUTATED
    its = generated_items(i)
    assert len(its) == 3
    fac, day = facility_day(i)
    out[i - 1] = doc(MUTATED, fac, day, "completed", "P17-%04d" % ((i * 7) % 600 + 1), its + [its[1]])
    return out


def text(lines):
    return "".join(ln + "\n" for ln in lines)


def main():
    os.makedirs(OUT, exist_ok=True)
    docs = [generated(i) for i in range(1, N + 1)] + planted()
    mut = mutate(docs)
    for ln in docs + mut:
        json.loads(ln)  # every line is valid JSON
    print("parsed back: %d + %d lines, all valid JSON; mutated document %s" % (len(docs), len(mut), MUTATED))
    files = {"visit-documents.jsonl": text(docs), "visit-documents-mutation.jsonl": text(mut),
             "visit-documents-empty.jsonl": ""}
    bad = 0
    for name, body in files.items():
        data = body.encode("utf-8")
        path = os.path.join(OUT, name)
        with open(path, "wb") as fh:
            fh.write(data)
        got = (body.count("\n"), len(data), hashlib.sha256(data).hexdigest())
        ok = got == EXPECTED[name]
        bad += not ok
        print("%s %s documents=%d bytes=%d sha256=%s expected_documents=%d expected_bytes=%d expected_sha256=%s"
              % ("MATCH" if ok else "MISMATCH", path, *got, *EXPECTED[name]))
    if bad:
        print("FIXTURE MISMATCH: stop and report (nothing changed)")
        return 1
    print("FIXTURES OK (3 files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
