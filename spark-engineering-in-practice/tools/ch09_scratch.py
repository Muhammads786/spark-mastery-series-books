"""Chapter 9 scratch copies and input copies (Section 9.6; ex01 n1-n12; ex02 n1-n4).

The accepted application labs/ch09/healix_layouts.py is never edited. Each
variant is written to labs/ch09/scratch_<name>.py by exact text replacements,
each of which must match exactly once (otherwise the tool refuses, exit 1).
The unified diff and the SHA-256 of every written file are printed.

Genuine Spark runs: n1-n6, n8, n12, 3a, 3b, 3d, 3f, ex02-n1..n4. Edited-checker
tests (labelled CHECKER TEST): n9-n11 (Section 9.6 3g). They edit the checker,
not Spark, and say nothing about Spark behaviour.

    python tools/ch09_scratch.py <variant>
    python tools/ch09_scratch.py --input-copies
    python tools/ch09_scratch.py --write-starter
"""
import difflib
import hashlib
import os
import sys

ACCEPTED = os.path.join("labs", "ch09", "healix_layouts.py")
STARTER = os.path.join("labs", "ch09", "starter", "healix_layouts_counter.py")
FIXED = os.path.join("labs", "ch09", "healix_layouts_fixed.py")

TZ_LINE = '        .config("spark.sql.session.timeZone", "UTC")\n'
L1_LINE = '            L1 = bookings_in.repartition(4)\n'
L2_LINE = '            L2 = bookings_in.repartition(4, "facility_key")\n'
L3_LINE = '            L3 = bookings_in.coalesce(1)\n'
CM_RULE = ('        if is_cross_midnight(row["start_epoch_s"], tzmap[row["facility_key"]]):\n'
           '            cross_midnight.add(1)\n')
A8_STEP = '                     ("A8", lambda: bookings_in.foreachPartition(count_acc))]\n'
INFO_LINE = '            info = list(worker_info.value)\n'
CM_VALUE = '            cm_value = cross_midnight.value\n'
COUNT_ACC_DEF = 'def count_acc(rows):\n'
COUNT_ACC_TZ = '    tzmap = tz_bc.value\n    fingerprint = '
G_CROSS = ('def g_cross(row):\n'
           '    """An accumulator added to inside a transformation (ex01 n8, ex02 n1-n2)."""\n'
           '    if is_cross_midnight(row["start_epoch_s"], tz_bc.value[row["facility_key"]]):\n'
           '        cross_midnight.add(1)\n'
           '    return row\n\n\n')
UDF_3D = (CM_VALUE +
          '            # 3d (measured, no fixed expectation): an accumulator added in a transformation\n'
          '            udf_calls = sc.accumulator(0)\n'
          '            tz_copy = dict(tz_dict)\n'
          '            def cm_udf_fn(start_epoch_s, key):\n'
          '                udf_calls.add(1)\n'
          '                return is_cross_midnight(start_epoch_s, tz_copy[key])\n'
          '            cm_udf = F.udf(cm_udf_fn, "boolean")\n'
          '            filtered = bookings_in.where(cm_udf("start_epoch_s", "facility_key"))\n'
          '            print("3d udf_calls before first count = %d" % udf_calls.value)\n'
          '            sc.setJobGroup("ch09-3d-udf", "ch09-3d-udf: filtered.count() twice (experiment)")\n'
          '            print("3d count 1 = %d" % filtered.count())\n'
          '            print("3d udf_calls after first count = %d" % udf_calls.value)\n'
          '            print("3d count 2 = %d" % filtered.count())\n'
          '            print("3d udf_calls after second count = %d" % udf_calls.value)\n')

CHECKER = "CHECKER TEST (edits the checker, not Spark)"
GENUINE = "genuine Spark run"


def variants():
    return {
        "n1": (GENUINE, "ACCEPTED", [(TZ_LINE, TZ_LINE + '        .config("spark.sql.adaptive.enabled", "false")\n'
                                      '        .config("spark.sql.shuffle.partitions", "4")\n')]),
        "n2": (GENUINE, "ACCEPTED", [(L2_LINE, L2_LINE.replace('"facility_key"', '"appointment_id"'))]),
        "n3": (GENUINE, "ACCEPTED", [(L3_LINE, '            L3 = bookings_in.repartition(1)\n')]),
        "n4": (GENUINE, "ACCEPTED", [(L3_LINE, '            L3 = bookings_in.coalesce(4)\n')]),
        "n5": (GENUINE, "ACCEPTED", [('"normal": "data/healix/ch09/appointments.csv"',
                                      '"normal": "output/ch09/negatives/appointments_n5.csv"')]),
        "n6": (GENUINE, "ACCEPTED", [(CM_RULE,
                                      '        if (datetime.fromtimestamp(row["start_epoch_s"]).date()  # n6/3f: naive\n'
                                      '                != datetime.fromtimestamp(row["start_epoch_s"], timezone.utc).date()):\n'
                                      '            cross_midnight.add(1)\n')]),
        "n8": (GENUINE, "ACCEPTED", [(COUNT_ACC_DEF, G_CROSS + COUNT_ACC_DEF),
                                     (A8_STEP, '                     ("A8", lambda: bookings_in.rdd.map(g_cross))]'
                                               '  # n8: no action follows\n')]),
        "n9": (CHECKER, "ACCEPTED", [(INFO_LINE, INFO_LINE +
                                      '            records[1] = [r for r in records[1] if r["partition"] != 3]'
                                      '  # n9 checker test\n')]),
        "n10": (CHECKER, "ACCEPTED", [(INFO_LINE, INFO_LINE +
                                       '            records[2] = records[2] + [dict(r) for r in records[2] if r["partition"] == 0]'
                                       '  # n10 checker test\n')]),
        "n11": (CHECKER, "ACCEPTED", [(INFO_LINE, INFO_LINE +
                                       '            records[0][0] = dict(records[0][0], clinics=dict(records[0][0]["clinics"],'
                                       ' **{"HX-CBD": records[0][0]["clinics"].get("HX-CBD", 0) + 1}))'
                                       '  # n11 checker test\n')]),
        "n12": (GENUINE, "ACCEPTED", [(COUNT_ACC_TZ, '    tzmap = tz_bc.value\n'
                                       '    print(cross_midnight.value)  # n12 / 3e: read inside a task\n'
                                       '    fingerprint = ')]),
        "3a": (GENUINE, "ACCEPTED", [(L1_LINE, '            L1 = bookings_in.repartition(8)\n')]),
        "3b": (GENUINE, "ACCEPTED", [(L2_LINE, '            L2 = bookings_in.repartition(8, "facility_key")\n')]),
        "3d": (GENUINE, "ACCEPTED", [(CM_VALUE, UDF_3D)]),
        "ex02-n1": (GENUINE, "FIXED", [(COUNT_ACC_DEF, G_CROSS + COUNT_ACC_DEF), (CM_RULE, ""),
                                       (A8_STEP, '                     ("A8", lambda: (bookings_in.foreachPartition(count_acc),'
                                                 ' bookings_in.rdd.map(g_cross)))]  # ex02 n1: map, no action\n')]),
        "ex02-n2": (GENUINE, "FIXED", [(COUNT_ACC_DEF, G_CROSS + COUNT_ACC_DEF), (CM_RULE, ""),
                                       (A8_STEP, '                     ("A8", lambda: (bookings_in.foreachPartition(count_acc),'
                                                 ' (lambda m: (m.count(), m.count()))(bookings_in.rdd.map(g_cross))))]'
                                                 '  # ex02 n2: map counted twice\n')]),
        "ex02-n3": (GENUINE, "FIXED", [(COUNT_ACC_TZ, '    tzmap = tz_bc.value\n'
                                        '    print(cross_midnight.value)  # ex02 n3: read inside a task\n'
                                        '    fingerprint = ')]),
        "ex02-n4": (GENUINE, "FIXED", [(CM_RULE, ""),
                                       (A8_STEP, '                     ("A8", lambda: (bookings_in.foreachPartition(count_acc),'
                                                 ' cross_midnight.add(sum(1 for r in bookings_in.collect()'
                                                 ' if is_cross_midnight(r["start_epoch_s"], tz_dict[r["facility_key"]])))))]'
                                                 '  # ex02 n4: counted on the driver (breaks spec section 5)\n')]),
    }


STARTER_EDITS = [
    ("tz_bc = None\ndriver_counter = 0\n", "tz_bc = None\ndriver_counter = 0\ncross_midnight_count = 0\n"),
    ('    """A8: accumulators added to inside an action; the broadcast dictionary read with .value."""\n',
     '    """A8: accumulators added to inside an action; the broadcast dictionary read with .value."""\n'
     '    global cross_midnight_count\n'),
    ('            cross_midnight.add(1)\n    worker_info.add([{"action": "A8"',
     '            cross_midnight_count += 1\n    worker_info.add([{"action": "A8"'),
    (CM_VALUE, '            cm_value = cross_midnight_count\n'),
]


def sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def edit(src, edits, name):
    out = src
    for old, new in edits:
        hits = out.count(old)
        if hits != 1:
            print("REFUSED %s: edit anchor found %d times (expected 1): %r" % (name, hits, old[:80]))
            return None
        out = out.replace(old, new, 1)
    return out


def write(src_path, src, dst, out, label):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    with open(dst, "w", encoding="utf-8") as fh:
        fh.write(out)
    print("%s; base %s (sha256 %s)" % (label, src_path, sha(src_path)))
    sys.stdout.writelines(difflib.unified_diff(src.splitlines(True), out.splitlines(True),
                                               fromfile=src_path, tofile=dst))
    print("wrote %s bytes=%d sha256=%s" % (dst, os.path.getsize(dst), sha(dst)))


def apply(name):
    table = variants()
    if name not in table:
        print("unknown variant %s; known: %s" % (name, ", ".join(sorted(table))))
        return 1
    kind, base, edits = table[name]
    src_path = ACCEPTED if base == "ACCEPTED" else FIXED
    with open(src_path, encoding="utf-8") as fh:
        src = fh.read()
    out = edit(src, edits, name)
    if out is None:
        return 1
    dst = os.path.join("labs", "ch09", "scratch_%s.py" % name.replace("-", "_"))
    write(src_path, src, dst, out, "variant %s: %s" % (name, kind))
    return 0


def write_starter():
    with open(ACCEPTED, encoding="utf-8") as fh:
        src = fh.read()
    out = edit(src, STARTER_EDITS, "starter")
    if out is None:
        return 1
    write(ACCEPTED, src, STARTER, out, "ex02 starter (one change: cross_midnight as a module-level integer)")
    return 0


def input_copies():
    src = os.path.join("data", "healix", "ch09", "appointments.csv")
    with open(src, "rb") as fh:
        data = fh.read()
    old, new = b"\nA8-00002,P8-00002,", b"\nA8-00001,P8-00002,"
    if data.count(old) != 1:
        print("REFUSED appointments_n5.csv: anchor found %d times" % data.count(old))
        return 1
    out = data.replace(old, new, 1)
    os.makedirs(os.path.join("output", "ch09", "negatives"), exist_ok=True)
    dst = os.path.join("output", "ch09", "negatives", "appointments_n5.csv")
    with open(dst, "wb") as fh:
        fh.write(out)
    print("input copy %s: %r -> %r bytes=%d sha256=%s" % (dst, old.strip(), new.strip(), len(out),
                                                           hashlib.sha256(out).hexdigest()))
    return 0


def main(argv):
    if argv == ["--input-copies"]:
        return input_copies()
    if argv == ["--write-starter"]:
        return write_starter()
    if len(argv) != 1:
        print(__doc__)
        return 2
    return apply(argv[0])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
