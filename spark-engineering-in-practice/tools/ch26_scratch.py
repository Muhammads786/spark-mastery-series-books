"""Chapter 26 scratch copies (Section 26.6 3a-3g; ex01 n1-n3; ex02 n1-n2; the Section 26.7 pause after A8).

The verified files are never edited. Each variant is written to its own directory labs/ch26/scratch/<name>/
holding a copy of the application and of the module it imports (the application's LAYOUT_DIR points there),
and writes under output/ch26/scratch/<name>/<mode>/ (Section 26.6). Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every written
file are printed.

    python tools/ch26_scratch.py <variant>
    python labs/ch26/scratch/<variant>/healix_layout.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch26")
APP, MOD = os.path.join(L, "healix_layout.py"), os.path.join(L, "layout.py")
EX02_APP = os.path.join(L, "ex02", "healix_layout.py")
DIR_REF = 'LAYOUT_DIR = os.path.join("labs", "ch26")\n'
OUT_REF = 'OUT_BASE = os.path.join("output", "ch26")\n'
APPEND_ROW = '        run("W1", lambda: [daily_writer(d).parquet(paths["events"]) for d in days])\n'
COMPACT = '    return df.repartition("facility_code").write.mode("overwrite").partitionBy("facility_code")\n'
CAPPED = '        run("W4", lambda: capped_writer(events, RECORDS_CAP).parquet(paths["capped"]))\n'
W2 = '        run("W2", lambda: compact_writer(events).parquet(paths["compact"]))\n'
W2_LOOP_END = '.parquet(paths["compact"])\n                           for c in CLINICS])\n'
INPUTS = 'INPUTS = {"normal": DAILY, "empty": [EMPTY],\n'
STOP = '        if mode == "mutation" or checks.status("P1") == "FAIL":\n'
C1 = '        run("C1", lambda: base.cache())\n'
A6_READ = '        read_storage("A6", True)\n'
A7 = ('        a7 = sorted(((r["facility_code"], r["status"], r["appointments"]) for r in run("A7", lambda: cs.collect())),\n'
      '                    key=row_key)\n')
A8 = '        a8 = sorted((str(r["event_date"]), r["appointments"]) for r in run("A8", lambda: dr.collect()))\n'
C2 = '        run("C2", lambda: base.unpersist(blocking=True))\n'
CENSUS = """        n = sum(1 for f in files if f.startswith("part-") and f.endswith(".parquet")
                and os.path.isfile(os.path.join(path, f)) and not os.path.islink(os.path.join(path, f)))
"""


def variants():
    """name -> (what it shows, base application, app edits, module edits)."""
    return {
        "3a": ("daily_writer(day.coalesce(1))", APP,
               [(APPEND_ROW, APPEND_ROW.replace("daily_writer(d)", "daily_writer(d.coalesce(1))").replace(
                   "\n", "  # 3a\n"))], []),
        "3b": ("compact_writer without the repartition", APP, [],
               [(COMPACT, '    return df.write.mode("overwrite").partitionBy("facility_code")  # 3b: no repartition\n')]),
        "3c": ("compact_writer with repartition(4)", APP, [],
               [(COMPACT, COMPACT.replace('repartition("facility_code")', "repartition(4)").replace("\n", "  # 3c\n"))]),
        "3d": ("capped_writer(..., 1)", APP, [(CAPPED, CAPPED.replace("RECORDS_CAP", "1").replace("\n", "  # 3d\n"))],
               []),
        "3e": ("the mutation file in normal mode, P1's stop removed", APP,
               [(INPUTS, 'INPUTS = {"normal": [MUTATION_FILE if p.endswith("-17.csv") else p for p in DAILY],  # 3e\n'
                         '          "empty": [EMPTY],\n'),
                (STOP, '        if mode == "mutation":  # 3e: P1 does not stop\n')], []),
        "3f": ("K2's first storage read moved to straight after cache() (and a recorded read after A7)", APP,
               [(C1, C1 + '        read_storage("C1", True)  # 3f: before A6\n'), (A6_READ, "        # 3f: moved before A6\n"),
                (A7, A7 + '        print("3f STORAGE after A7 (recorded, not judged): %s" % (\n'
                          '            json.dumps(get_json(base_url + "/storage/rdd"), sort_keys=True) if ui_url else "no UI"))\n')],
               []),
        "3g": ("compact written with mode(append), W2 run twice", APP, [(W2, W2 + W2.replace("\n", "  # 3g: twice\n"))],
               [(COMPACT, COMPACT.replace('mode("overwrite")', 'mode("append")').replace("\n", "  # 3g\n"))]),
        "n1": ("census counts every regular file", APP, [],
               [(CENSUS, "        n = sum(1 for f in files if os.path.isfile(os.path.join(path, f)))  # n1: every file\n")]),
        "n2": ('compact_writer with repartition("status")', APP, [],
               [(COMPACT, COMPACT.replace('repartition("facility_code")', 'repartition("status")').replace(
                   "\n", "  # n2\n"))]),
        "n3": ("no base.unpersist()", APP, [(C2, '        run("C2", lambda: None)  # n3: no unpersist\n')], []),
        "ex02-n1": ("ex02: the loop with mode(append)", EX02_APP,
                    [(W2_LOOP_END, W2_LOOP_END.replace('.parquet(', '.mode("append").parquet(', 1).replace(
                        "for c in CLINICS])\n", "for c in CLINICS])  # ex02 n1\n"))], []),
        "ex02-n1-rerun": ("ex02: the loop with mode(append), W2 run twice in the same output", EX02_APP,
                          [(W2_LOOP_END, W2_LOOP_END.replace('.parquet(', '.mode("append").parquet(', 1).replace(
                              "for c in CLINICS])\n", "for c in CLINICS])  # ex02 n1\n" + "        run(\"W2\", lambda: "
                              "[compact_writer(events.where(F.col(\"facility_code\") == c)).mode(\"append\")"
                              ".parquet(paths[\"compact\"])\n                           for c in CLINICS])  # rerun\n"))],
                          []),
        "ex02-n2": ("ex02: the loop with option(partitionOverwriteMode, dynamic)", EX02_APP,
                    [(W2_LOOP_END, W2_LOOP_END.replace('.parquet(', '.option("partitionOverwriteMode", "dynamic")'
                                                       '.parquet(', 1).replace("for c in CLINICS])\n",
                                                                              "for c in CLINICS])  # ex02 n2\n"))], []),
        "see-a8": ("Section 26.7: with --pause, also pause after A8 (the cache filled); no pause at the end", APP,
                   [(A8, A8 + '        if pause:  # see-a8: the Storage tab while the cache is filled\n'
                              '            print("UI open at %s (after A8, cache filled) - press Enter to continue" % ui_url)\n'
                              '            sys.stdout.flush()\n'
                              '            input()\n'
                              '            pause = False\n')], []),
    }


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply_edits(src, edits, label):
    with open(src, encoding="utf-8") as fh:
        text = fh.read()
    out = text
    for old, new in edits:
        n = out.count(old)
        if n != 1:
            print("REFUSED %s: replacement target found %d times in %s: %r" % (label, n, src, old[:80]))
            sys.exit(1)
        out = out.replace(old, new)
    return text, out


def write(path, text):
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    print("wrote %s bytes=%d sha256=%s" % (path, os.path.getsize(path), sha256(path)))


def main(argv):
    table = variants()
    if len(argv) != 1 or argv[0] not in table:
        sys.stderr.write("usage: ch26_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF, 'LAYOUT_DIR = os.path.join("labs", "ch26", "scratch", "%s")  # scratch copy\n' % name),
                 (OUT_REF, 'OUT_BASE = os.path.join("output", "ch26", "scratch", "%s")  # scratch output\n' % name)
                 ] + app_edits
    results = [(app, "healix_layout.py") + apply_edits(app, app_edits, name),
               (MOD, "layout.py") + apply_edits(MOD, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_layout.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
