"""Chapter 25 scratch copies (Section 25.6 3a-3g; ex01 n1-n3; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch25/scratch/<name>/
holding a copy of the application and of the module it imports (the application's JOINS_DIR points there).
The Chapter 25 application writes no files. Every change is an exact text replacement that must match exactly
once (otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every written file are printed.
3d, n2 and the ex02 variants add the fourth action A8 by_salting(...).collect() with the same edits as the ex02
starter application (nb-tools/derive_s06_ch25_ex02.py).

    python tools/ch25_scratch.py <variant>
    python labs/ch25/scratch/<variant>/healix_joins.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch25")
APP, MOD = os.path.join(L, "healix_joins.py"), os.path.join(L, "joins.py")
EX02_APP, EX02_MOD = os.path.join(L, "ex02", "healix_joins.py"), os.path.join(L, "ex02", "joins.py")
DIR_REF = {APP: 'JOINS_DIR = os.path.join("labs", "ch25")\n',
           EX02_APP: 'JOINS_DIR = os.path.join("labs", "ch25", "ex02")\n'}
A8_EDITS = [
    ('ACTIONS = (("A5", "merge"), ("A6", "broadcast"), ("A7", "isolate"))\n',
     'ACTIONS = (("A5", "merge"), ("A6", "broadcast"), ("A7", "isolate"), ("A8", "salting"))  # A8 added\n'),
    ('COMPARED = {"A6": "B2", "A7": "B3"}\n', 'COMPARED = {"A6": "B2", "A7": "B3", "A8": "B4"}  # B4 added\n'),
    ('STAGE_LABELS = ("A5", "A7")\n', 'STAGE_LABELS = ("A5", "A7", "A8")  # A8 recorded, not judged\n'),
    ('          ("A7", "isolate", "A7 consent report: isolate"))\n',
     '          ("A7", "isolate", "A7 consent report: isolate"),\n'
     '          ("A8", "salting", "A8 consent report: salting"))  # label register row 13\n'),
    ('"B1", "B2", "B3", "J1", "U1",\n', '"B1", "B2", "B3", "B4", "J1", "U1",\n'),
    ('BUSINESS = ("R1", "R2", "D1", "K1", "B1", "B2", "B3", "J1")\n',
     'BUSINESS = ("R1", "R2", "D1", "K1", "B1", "B2", "B3", "B4", "J1")\n'),
]
SESSION = '             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))\n'
AQE = '             .config("spark.sql.adaptive.enabled", "false")\n'
V0_LINE = '               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4"}\n'
V0_BCAST = """        if str(settings["spark.sql.autoBroadcastJoinThreshold"]).strip() in ("-1", "-1b"):
            v0.append("spark.sql.autoBroadcastJoinThreshold=-1 expected not -1")
"""
FILES = 'FILES = {"normal": EXTRACT, "empty": EMPTY, "mutation": ORPHAN_FILE}\n'
STOP = '        stop = [c for c in ("R1", "R2", "D1", "K1") if checks.status(c) == "FAIL"]\n'
ROWS = '    return sorted((r["facility_code"], r["sms_consent"], r["appointments"]) for r in rows)\n'
MERGE = '    return consent_report(appointments.join(patients.hint("merge"), "patient_id"))\n'
BCAST = '    return consent_report(appointments.join(F.broadcast(patients), "patient_id"))\n'
REST = """    rest_branch = (appointments.where(F.col("patient_id") != hot)
                   .join(patients.where(F.col("patient_id") != hot).hint("merge"), "patient_id").select(*cols))
"""
SALTED = '    salted = appointments.withColumn("salt", F.pmod(F.col("source_sequence"), F.lit(salts)))\n'
COPIES = '    copies = patients.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(salts - 1))))\n'
STARTER_COPIES = '    copies = patients.withColumn("salt", F.explode(F.sequence(F.lit(1), F.lit(salts))))\n'
HITS = '    hits = [a for a in attempts if _int(a, "shuffleReadRecords") > 0 and _int(a, "shuffleWriteRecords") > 0]\n'
TIE_NORMAL = [(FILES, 'FILES = {"normal": ORPHAN_FILE, "empty": EMPTY, "mutation": ORPHAN_FILE}  # 3f\n'),
              (STOP, '        stop = [c for c in ("R1", "R2", "D1") if checks.status(c) == "FAIL"]  # 3f: K1 does not stop\n')]


def variants():
    """name -> (what it shows, base application, app edits, base module, module edits)."""
    return {
        "3a": ("by_merge without the merge hint", APP, [], MOD,
               [(MERGE, '    return consent_report(appointments.join(patients, "patient_id"))  # 3a: no hint\n')]),
        "3b": ("autoBroadcastJoinThreshold -1, every hint kept (V0 expects -1 in this copy)", APP,
               [(SESSION, SESSION + '             .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # 3b\n'),
                (V0_BCAST, "        # 3b: broadcast off is expected in this copy\n")], MOD, []),
        "3b-no-broadcast": ("3b and by_broadcast without broadcast()", APP,
                            [(SESSION, SESSION + '             .config("spark.sql.autoBroadcastJoinThreshold", "-1")'
                              '  # 3b\n'), (V0_BCAST, "        # 3b: broadcast off is expected in this copy\n")], MOD,
                            [(BCAST, '    return consent_report(appointments.join(patients, "patient_id"))'
                              '  # 3b: no broadcast()\n')]),
        "3c": ("200 shuffle partitions (V0 expects 200 in this copy; Q2-Q4 still check 4)", APP,
               [(SESSION, '             .config("spark.sql.shuffle.partitions", "200")  # 3c\n'),
                (V0_LINE, V0_LINE.replace('"4"}', '"200"}  # 3c'))], MOD, []),
        "3d": ("a fourth action A8 by_salting(appointments, patients, SALTS).collect()", APP, A8_EDITS, MOD, []),
        "3e": ("broadcast the wrong side: broadcast(appointments).join(patients)", APP, [], MOD,
               [(BCAST, '    return consent_report(F.broadcast(appointments).join(patients, "patient_id"))'
                 '  # 3e: the wrong side\n')]),
        "3f": ("the mutation file in normal mode, K1's stop removed", APP, TIE_NORMAL, MOD, []),
        "3f-left": ("3f with by_merge as a left join (a null consent printed as <null>)", APP,
                    TIE_NORMAL + [(ROWS, '    return sorted((r["facility_code"], r["sms_consent"] if r["sms_consent"] '
                                         'is not None else "<null>",\n                   r["appointments"]) for r in '
                                         'rows)  # 3f-left: a null consent printed\n')], MOD,
                    [(MERGE, '    return consent_report(appointments.join(patients.hint("merge"), "patient_id", '
                             '"left"))  # 3f: left join\n')]),
        "3g": ("AQE on (V0 expects true in this copy)", APP,
               [(AQE, '             .config("spark.sql.adaptive.enabled", "true")  # 3g\n'),
                (V0_LINE, V0_LINE.replace('"spark.sql.adaptive.enabled": "false"',
                                          '"spark.sql.adaptive.enabled": "true"').replace("}\n", "}  # 3g\n"))],
               MOD, []),
        "n1": ("by_isolating's rest branch without its two != hot filters", APP, [], MOD,
               [(REST, '    rest_branch = appointments.join(patients.hint("merge"), "patient_id").select(*cols)'
                       '  # n1: no filters\n')]),
        "n2": ("by_salting with the salt on the appointments only (the register keeps salt 0), as A8", APP,
               A8_EDITS, MOD, [(COPIES, '    copies = patients.withColumn("salt", F.lit(0))  # n2: no replication\n')]),
        "n3": ("join_stage replaced by the stage with the most tasks", APP, [], MOD,
               [(HITS, '    hits = [max(attempts, key=lambda a: _int(a, "numTasks"))] if attempts else []'
                       '  # n3: the most tasks\n')]),
        "ex02-n1": ("ex02: the register replicated over sequence(0, salts)", EX02_APP, [], EX02_MOD,
                    [(STARTER_COPIES, '    copies = patients.withColumn("salt", F.explode(F.sequence(F.lit(0), '
                                      'F.lit(salts))))  # ex02 n1\n')]),
        "ex02-n2": ("ex02: the appointments salted pmod(source_sequence, salts) + 1", EX02_APP, [], EX02_MOD,
                    [(SALTED, '    salted = appointments.withColumn("salt", F.pmod(F.col("source_sequence"), '
                              'F.lit(salts)) + 1)  # ex02 n2\n')]),
        "ex02-n3": ("ex02: rand() for the appointments' salt (record; rejected even if it passes)", EX02_APP, [],
                    EX02_MOD, [(SALTED, '    salted = appointments.withColumn("salt", F.floor(F.rand() * salts)'
                                        '.cast("bigint"))  # ex02 n3\n'),
                               (STARTER_COPIES, COPIES.replace("\n", "  # ex02 n3: salts 0..salts-1\n"))]),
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
        sys.stderr.write("usage: ch25_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF[app], 'JOINS_DIR = os.path.join("labs", "ch25", "scratch", "%s")  # scratch copy\n'
                  % name)] + app_edits
    results = [(app, "healix_joins.py") + apply_edits(app, app_edits, name),
               (mod, "joins.py") + apply_edits(mod, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_joins.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
