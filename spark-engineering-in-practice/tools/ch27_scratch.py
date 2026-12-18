"""Chapter 27 scratch copies (Section 27.6 3a-3h; ex01 n1-n4; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch27/scratch/<name>/
holding a copy of the application and of the module it imports (the application's ADAPTIVE_DIR points there),
and writes under output/ch27/scratch/<name>/<mode>/ (Section 27.6). Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1); a setting is changed by one override line after the
FORMS dictionary (module) and, where the experiment says so, after V0's table (application). The unified diff and
the SHA-256 of every written file are printed.

    python tools/ch27_scratch.py <variant>
    python labs/ch27/scratch/<variant>/healix_adaptive.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch27")
APP, MOD = os.path.join(L, "healix_adaptive.py"), os.path.join(L, "adaptive.py")
EX02_APP, EX02_FIXED = os.path.join(L, "ex02", "healix_adaptive.py"), os.path.join(L, "ex02", "fixed", "healix_adaptive.py")
DIR_REF = 'ADAPTIVE_DIR = os.path.join("labs", "ch27")\n'
OUT_REF = 'OUT_BASE = os.path.join("output", "ch27")\n'
FORMS_END = "_JOINS = ("            # the first line after FORMS in the module
TABLE_END = "EXPECTED_SESSION = {"  # the first line after TABLE in the application
NAMES = ("spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions", "spark.sql.autoBroadcastJoinThreshold",
         "spark.sql.adaptive.autoBroadcastJoinThreshold", "spark.sql.adaptive.coalescePartitions.enabled",
         "spark.sql.adaptive.skewJoin.enabled", "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
         "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
         "spark.sql.adaptive.advisoryPartitionSizeInBytes", "spark.sql.files.maxPartitionBytes")
LABEL = {"static": "A4", "aqe": "A5", "runtime-broadcast": "A6", "skew-split": "A7"}
COMPRESS_MOD = ('                    "spark.sql.autoBroadcastJoinThreshold": "-1", "spark.shuffle.compress": "false"}\n')
COMPRESS_APP = ('                    "spark.sql.autoBroadcastJoinThreshold": "-1", "spark.shuffle.compress": "false"}\n')
JOIN_STAGE = "                    try:\n                        st = join_stage(attempts)\n"
CAND = '                        cand = sum(1 for a in attempts if a.get("shuffleReadRecords", 0) > 0\n'
FINAL_FROM_P = ("                facts = initial_facts(plans[plabel])\n"
                "                finals[lb] = (facts[\"joins\"], {\"true\": True, \"false\": False}.get(facts[\"final\"]))\n")
COMPLETED = '                    if all(e is not None and e.get("status") == "COMPLETED" for e in found.values()):\n'


def form_set(tag, form, changes, table=True, table_none=()):
    """Module override lines (and, if table, the matching V0 table lines) for {setting: value} in one form."""
    mod = "".join('FORMS["%s"]["%s"] = "%s"  # %s\n' % (form, k, v, tag) for k, v in changes.items())
    app = ""
    lb = LABEL[form]
    if table:
        app += "".join('TABLE["%s"] = TABLE["%s"][:%d] + ("%s",) + TABLE["%s"][%d:]  # %s\n' % (
            lb, lb, NAMES.index(k), v, lb, NAMES.index(k) + 1, tag) for k, v in changes.items())
    app += "".join('TABLE["%s"] = TABLE["%s"][:%d] + (None,) + TABLE["%s"][%d:]  # %s: V0 does not check it\n' % (
        lb, lb, NAMES.index(k), lb, NAMES.index(k) + 1, tag) for k in table_none)
    mod_edits = [(FORMS_END, mod + FORMS_END)] if mod else []
    app_edits = [(TABLE_END, app + TABLE_END)] if app else []
    return app_edits, mod_edits


def variants():
    """name -> (what it shows, base application, app edits, module edits)."""
    v = {}

    def add(name, what, base, edits):
        v[name] = (what, base) + edits

    add("3a", "F1 with coalescePartitions.enabled=false", APP,
        form_set("3a", "aqe", {"spark.sql.adaptive.coalescePartitions.enabled": "false"}))
    add("3b", "F2 with the planner's threshold at 10485760 (V0's check of that one setting removed)", APP,
        form_set("3b", "runtime-broadcast", {"spark.sql.autoBroadcastJoinThreshold": "10485760"}, table=False,
                 table_none=("spark.sql.autoBroadcastJoinThreshold",)))
    add("3c", "F3 with the three skew settings at their defaults", APP,
        form_set("3c", "skew-split", {"spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5.0",
                                      "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
                                      "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB"}))
    add("3d", "F3 with maxPartitionBytes at its default, 128MB", APP,
        form_set("3d", "skew-split", {"spark.sql.files.maxPartitionBytes": "128MB"}))
    v["3e"] = ("explain(mode=formatted) of A5's DataFrame again after its collect (recorded)", APP,
               [("EXPLAIN_AFTER = ()\n", 'EXPLAIN_AFTER = ("A5",)  # 3e\n')], [])
    add("3f", "F1 with shuffle.partitions=4", APP, form_set("3f", "aqe", {"spark.sql.shuffle.partitions": "4"}))
    v["3g"] = ("A5's DataFrame collected a second time under the new label A10 (recorded)", APP,
               [("SECOND_COLLECT = {}\n", 'SECOND_COLLECT = {"A5": "A10"}  # 3g\n')], [])
    v["3h"] = ("spark.shuffle.compress left at Spark's default (removed from SESSION_SETTINGS and from V0)", APP,
               [(COMPRESS_APP, '                    "spark.sql.autoBroadcastJoinThreshold": "-1"}  # 3h: no compress\n')],
               [(COMPRESS_MOD, '                    "spark.sql.autoBroadcastJoinThreshold": "-1"}  # 3h: no compress\n')])
    add("n1", "FORMS[runtime-broadcast]: 10485760 given to the planner's threshold, not AQE's", APP,
        ([], form_set("n1", "runtime-broadcast", {"spark.sql.autoBroadcastJoinThreshold": "10485760",
                                                  "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"})[1]))
    add("n1-no-v0", "n1 with V0's form check removed for A6", APP,
        (form_set("n1", "runtime-broadcast", {}, table=False, table_none=NAMES)[0],
         form_set("n1", "runtime-broadcast", {"spark.sql.autoBroadcastJoinThreshold": "10485760",
                                              "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"})[1]))
    add("n2", "FORMS[skew-split] with skewJoin.enabled=false (V0's table changed to match)", APP,
        form_set("n2", "skew-split", {"spark.sql.adaptive.skewJoin.enabled": "false"}))
    v["n3"] = ("join_stage() given every stage attempt of the application (/stages)", APP,
               [(JOIN_STAGE, '                    all_attempts = [a for a in get_json("%s/stages" % base) '
                             'if a.get("status") != "SKIPPED"]  # n3\n'
                             "                    try:\n                        st = join_stage(all_attempts)  # n3\n"),
                (CAND, CAND.replace("for a in attempts", "for a in all_attempts").rstrip("\n") + "  # n3\n")],
               [])
    v["n4"] = ("SESSION_SETTINGS without spark.shuffle.compress (V0 unchanged)", APP, [],
               [(COMPRESS_MOD, '                    "spark.sql.autoBroadcastJoinThreshold": "-1"}  # n4: no compress\n')])
    v["ex02-n1"] = ("ex02: explain(mode=formatted) again after the action, and parse that text", EX02_APP,
                    [(FINAL_FROM_P, FINAL_FROM_P.replace("initial_facts(plans[plabel])",
                                                         "initial_facts(explain(dfs[lb]))  # ex02 n1: after the action"))],
                    [])
    v["ex02-n2"] = ("ex02: Q3 deleted", EX02_APP,
                    [('CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "K1", "Q1", "B1", "J1", "F1", "B2", "U1", "Q2", "Q3", '
                      '"U2", "U3", "U4",\n               "U5")\n',
                      'CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "K1", "Q1", "B1", "J1", "F1", "B2", "U1", "Q2", '
                      '"U2", "U3", "U4",\n               "U5")  # ex02 n2: Q3 deleted\n'),
                     ('PLAN = ("Q1", "Q2", "Q3")\n', 'PLAN = ("Q1", "Q2")  # ex02 n2\n')], [])
    v["ex02-n3"] = ("ex02: the SQL endpoint read without waiting for COMPLETED (the fixed application otherwise)",
                    EX02_FIXED, [(COMPLETED, '                    if all(e is not None for e in found.values()):  '
                                             '# ex02 n3: no wait for COMPLETED\n')], [])
    return v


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
        sys.stderr.write("usage: ch27_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(DIR_REF, 'ADAPTIVE_DIR = os.path.join("labs", "ch27", "scratch", "%s")  # scratch copy\n' % name),
                 (OUT_REF, 'OUT_BASE = os.path.join("output", "ch27", "scratch", "%s")  # scratch output\n' % name)
                 ] + app_edits
    results = [(app, "healix_adaptive.py") + apply_edits(app, app_edits, name),
               (MOD, "adaptive.py") + apply_edits(MOD, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_adaptive.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
