"""Chapter 8 scratch copies and input copies (Section 8.6; ex01 n1-n18; ex02 n1-n3).

The accepted application labs/ch08/healix_clinic_refs.py is never edited. Each
variant is written to labs/ch08/scratch_<name>.py by exact text replacements,
each of which must match exactly once (otherwise the tool refuses, exit 1).
The unified diff and the SHA-256 of every written file are printed.

Genuine Spark runs: n1-n5, n8, 3c-3f, ev-*, ex02-*. Edited-checker tests
(labelled CHECKER TEST): n6, n7, n9-n11, n13-n18. They edit the checker, not
Spark, and say nothing about Spark behaviour.

    python tools/ch08_scratch.py <variant> [--port N] [--source PATH]
    python tools/ch08_scratch.py --input-copies
"""
import difflib
import hashlib
import os
import sys

ACCEPTED = os.path.join("labs", "ch08", "healix_clinic_refs.py")
STARTER = os.path.join("labs", "ch08", "starter", "healix_clinic_refs_single.py")
FIXED = os.path.join("labs", "ch08", "healix_clinic_refs_fixed.py")

DATE_OLD = 'F.to_date(F.from_utc_timestamp(F.col("scheduled_start_utc"), F.col("timezone"))))'
SHUFFLE_LINE = '        .config("spark.sql.shuffle.partitions", "4")\n'
AQE_LINE = '        .config("spark.sql.adaptive.enabled", "false")\n'
P1_END = '            candidates = bookings_in\n            ran.add("P1")\n'
PLAN_CAPTURE = '            plan_text = buf.getvalue()\n'
STAGE_FETCH = '                s_text, s_err = rest.get("/stages/%d" % sid)\n'
STAGE_PARSE = '                s_doc, s_ok = parse_json(s_text)\n'
TASK_FETCH = '    t_text, t_err = rest.get(task_path)\n'
WINDOW_LINE = 'window_spec = Window.partitionBy("facility_code").orderBy("scheduled_start_utc", "appointment_id")'
REFS_LINE = 'clinic_refs = joined.withColumn("clinic_seq", F.row_number().over(window_spec))'

CHECKER = "CHECKER TEST (edits the checker, not Spark)"
GENUINE = "genuine Spark run"


def variants(port):
    return {
        "n1": (GENUINE, "ACCEPTED", [(DATE_OLD, 'F.to_date(F.col("scheduled_start_utc")))')]),
        "n2": (GENUINE, "ACCEPTED", [(P1_END, '            candidates = bookings_in\n'
                                      '            clinic_summary.count()  # n2: an action inside P1\n'
                                      '            ran.add("P1")\n')]),
        "n3": (GENUINE, "ACCEPTED", [(SHUFFLE_LINE, "")]),
        "n4": (GENUINE, "ACCEPTED", [('"normal": "data/healix/ch08/appointments.csv"',
                                      '"normal": "output/ch08/negatives/appointments_n4.csv"')]),
        "n5": (GENUINE, "ACCEPTED", [('"normal": "data/healix/ch08/appointments.csv"',
                                      '"normal": "output/ch08/negatives/appointments_n5.csv"')]),
        "n6": (CHECKER, "ACCEPTED", [(PLAN_CAPTURE, PLAN_CAPTURE +
                                      '            plan_text = ""  # n6 checker test: captured P2 emptied\n')]),
        "n7": (CHECKER, "ACCEPTED", [(PLAN_CAPTURE, PLAN_CAPTURE +
                                      '            plan_text = plan_text[:re.search(r"^\\(\\d+\\) ", plan_text, re.M).start()]'
                                      '  # n7 checker test: cut after the tree section\n')]),
        "n8": (GENUINE, "ACCEPTED", [(SHUFFLE_LINE, SHUFFLE_LINE + '        .config("spark.ui.enabled", "false")\n')]),
        "n9": (CHECKER, "ACCEPTED", [('A6_LOOKUP_GROUP = GROUP["A6"]', 'A6_LOOKUP_GROUP = "ch08-A6-typo"')]),
        "n10": (CHECKER, "ACCEPTED", [("(sid, aid, n_tasks + 1)", "(sid, aid, 2)")]),
        "n11": (CHECKER, "ACCEPTED", [(STAGE_FETCH, STAGE_FETCH +
                                       '                if s_text is not None and sid == max(stage_ids):\n'
                                       '                    s_text = "this is not JSON"  # n11 checker test: window stage response\n')]),
        "n13": (CHECKER, "ACCEPTED", [(TASK_FETCH, TASK_FETCH +
                                       '    if t_text is not None:  # n13 checker test: delete one recordsRead\n'
                                       '        _doc = json.loads(t_text)\n'
                                       '        del _doc[0]["taskMetrics"]["shuffleReadMetrics"]["recordsRead"]\n'
                                       '        t_text = json.dumps(_doc)\n')]),
        "n14": (CHECKER, "ACCEPTED", [(TASK_FETCH, TASK_FETCH +
                                       '    if t_text is not None:  # n14 checker test: append a copy of one entry\n'
                                       '        _doc = json.loads(t_text)\n'
                                       '        _doc.append(json.loads(json.dumps(_doc[0])))\n'
                                       '        t_text = json.dumps(_doc)\n')]),
        "n15": (CHECKER, "ACCEPTED", [(TASK_FETCH, TASK_FETCH +
                                       '    if t_text is not None:  # n15 checker test: task list replaced by {}\n'
                                       '        t_text = "{}"\n')]),
        "n16": (CHECKER, "ACCEPTED", [(STAGE_PARSE, STAGE_PARSE +
                                       '                if s_ok and isinstance(s_doc, list):  # n16 checker test: metric as a string\n'
                                       '                    for _a in s_doc:\n'
                                       '                        if isinstance(_a, dict) and is_int(_a.get("shuffleReadRecords")) and _a["shuffleReadRecords"] > 0:\n'
                                       '                            _a["shuffleReadRecords"] = str(_a["shuffleReadRecords"])\n')]),
        "n17": (CHECKER, "ACCEPTED", [(STAGE_PARSE, STAGE_PARSE +
                                       '                if s_ok and isinstance(s_doc, list) and len(s_doc) == 1 and isinstance(s_doc[0], dict) \\\n'
                                       '                        and is_int(s_doc[0].get("shuffleReadRecords")) and s_doc[0]["shuffleReadRecords"] > 0:\n'
                                       '                    s_doc = [dict(s_doc[0], attemptId=0, status="FAILED"),\n'
                                       '                             dict(s_doc[0], attemptId=1, status="COMPLETE")]  # n17 checker test: retry\n')]),
        "n18": (CHECKER, "ACCEPTED", [('    rest_base = ui_url + "/api/v1/applications/" + app_id\n',
                                       '    rest_base = "http://127.0.0.1:%d/api/v1/applications/" + app_id'
                                       '  # n18 checker test: blocking listener\n' % port)]),
        "3c": (GENUINE, "ACCEPTED", [(SHUFFLE_LINE, "")]),
        "3d": (GENUINE, "ACCEPTED", [(AQE_LINE, "")]),
        "3e": (GENUINE, "ACCEPTED", [(WINDOW_LINE, WINDOW_LINE.replace('partitionBy("facility_code")',
                                                                       'partitionBy("facility_code", "report_date_facility_local")'))]),
        "3f": (GENUINE, "ACCEPTED", [(WINDOW_LINE, WINDOW_LINE.replace('partitionBy("facility_code").', ''))]),
        "ev-default": (GENUINE, "ACCEPTED", [(SHUFFLE_LINE, SHUFFLE_LINE +
                                              '        .config("spark.eventLog.enabled", "true")\n'
                                              '        .config("spark.eventLog.dir", "file://" + __import__("os").path.abspath("output/ch08/events-default"))\n')]),
        "ev-plain": (GENUINE, "ACCEPTED", [(SHUFFLE_LINE, SHUFFLE_LINE +
                                            '        .config("spark.eventLog.enabled", "true")\n'
                                            '        .config("spark.eventLog.dir", "file://" + __import__("os").path.abspath("output/ch08/events-plain"))\n'
                                            '        .config("spark.eventLog.compress", "false")\n'
                                            '        .config("spark.eventLog.rolling.enabled", "false")\n')]),
        "ex02-n1": (GENUINE, "STARTER", [("joined.repartition(1).withColumn(", "joined.repartition(4).withColumn(")]),
        "ex02-n2": (GENUINE, "STARTER", [("joined.repartition(1).withColumn(", "joined.withColumn("),
                                         (WINDOW_LINE, WINDOW_LINE.replace('partitionBy("facility_code").', ''))]),
        "ex02-n3": (GENUINE, "STARTER", [("joined.repartition(1).withColumn(",
                                          'joined.repartition(4, "facility_code").withColumn(')]),
    }


def sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply(name, port):
    table = variants(port)
    if name not in table:
        print("unknown variant %s; known: %s" % (name, ", ".join(sorted(table))))
        return 1
    kind, base, edits = table[name]
    src_path = ACCEPTED if base == "ACCEPTED" else STARTER
    with open(src_path, encoding="utf-8") as fh:
        src = fh.read()
    out = src
    for old, new in edits:
        hits = out.count(old)
        if hits != 1:
            print("REFUSED %s: edit anchor found %d times (expected 1): %r" % (name, hits, old[:80]))
            return 1
        out = out.replace(old, new, 1)
    dst = os.path.join("labs", "ch08", "scratch_%s.py" % name.replace("-", "_"))
    with open(dst, "w", encoding="utf-8") as fh:
        fh.write(out)
    print("variant %s: %s; base %s (sha256 %s)" % (name, kind, src_path, sha(src_path)))
    sys.stdout.writelines(difflib.unified_diff(src.splitlines(True), out.splitlines(True),
                                               fromfile=src_path, tofile=dst))
    print("wrote %s bytes=%d sha256=%s" % (dst, os.path.getsize(dst), sha(dst)))
    return 0


def input_copies():
    src = os.path.join("data", "healix", "ch08", "appointments.csv")
    with open(src, "rb") as fh:
        data = fh.read()
    copies = {
        "appointments_n4.csv": (b"\nA8-00001,P8-00001,HX-CBD,", b"\nA8-00001,P8-00001,HX-ZZZ,"),
        "appointments_n5.csv": (b"\nA8-00002,P8-00002,", b"\nA8-00001,P8-00002,"),
    }
    os.makedirs(os.path.join("output", "ch08", "negatives"), exist_ok=True)
    for name, (old, new) in copies.items():
        if data.count(old) != 1:
            print("REFUSED %s: anchor found %d times" % (name, data.count(old)))
            return 1
        out = data.replace(old, new, 1)
        dst = os.path.join("output", "ch08", "negatives", name)
        with open(dst, "wb") as fh:
            fh.write(out)
        print("input copy %s: %r -> %r bytes=%d sha256=%s" % (dst, old.strip(), new.strip(), len(out),
                                                               hashlib.sha256(out).hexdigest()))
    return 0


def main(argv):
    if argv == ["--input-copies"]:
        return input_copies()
    if not argv:
        print(__doc__)
        return 2
    port = 0
    if "--port" in argv:
        i = argv.index("--port")
        port = int(argv[i + 1])
        argv = argv[:i] + argv[i + 2:]
    return apply(argv[0], port)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
