"""Chapter 10 scratch copies (Section 10.6; ex01 n1-n11; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own
directory labs/ch10/scratch/<name>/ holding a copy of the application
(healix_read_plan.py, which imports the planner beside it) and, unless the
variant removes it, a planner. Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1). The unified diff
and the SHA-256 of every written file are printed.

Genuine runs (Spark or planner): n1-n6, n7b, ex02-n1..n3 (3a = n1, 3b = n2,
3c = n4, 3d = n3). Edited-checker tests (labelled CHECKER TEST): n8-n11
(Section 10.6 3f). They edit the checker, not Spark, and say nothing about Spark.

    python tools/ch10_scratch.py <variant>
    python labs/ch10/scratch/<variant>/healix_read_plan.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

APP = os.path.join("labs", "ch10", "healix_read_plan.py")
PLANNER = os.path.join("labs", "ch10", "partition_planner.py")
STARTER_APP = os.path.join("labs", "ch10", "starter", "healix_read_plan_starter.py")
COLLEAGUE = os.path.join("labs", "ch10", "starter", "partition_planner_colleague.py")
FIXED_APP = os.path.join("labs", "ch10", "healix_read_plan_fixed.py")
FIXED = os.path.join("labs", "ch10", "partition_planner_fixed.py")

TOTAL = "    total = sum(size + open_cost for size in file_sizes)\n"
SORT = "    pieces = sorted(pieces, key=lambda piece: -piece[2])\n"
CHARGE = "        total += piece[2] + open_cost\n"
DIV = "max(open_cost, total // min_partitions)"
READ_K = ('                    read_k = reader(feed_schema).csv(files).select(\n'
          '                        *feed_schema.fieldNames(), F.col("_metadata.file_name").alias("source_file"))\n')
TZ_LINE = '        .config("spark.sql.session.timeZone", "UTC")\n'
HOOK = "            # (checker-test hook: records as gathered)\n"
FETCH = "                exec_doc, exec_raw, exec_state, exec_requests = fetch_executors(exec_url)\n"
EXEC_URL = '            exec_url = "%s/api/v1/applications/%s/executors" % (ui_url, app_id) if ui_url else None\n'
RETURN_DP = "    return default_parallelism\n"
CORES = "CORES = 8  # our cluster has 8 cores\n"
DP_LINE = "        dp = sc.defaultParallelism\n"

CHECKER = "CHECKER TEST (edits the checker, not Spark)"
GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app edits), (planner source, planner file name, planner edits) or None)."""
    return {
        "n1": (GENUINE, (APP, []), (PLANNER, "partition_planner.py",
                                    [(TOTAL, "    total = sum(file_sizes)  # n1/3a: no open cost in the total\n")])),
        "n2": (GENUINE, (APP, []), (PLANNER, "partition_planner.py",
                                    [(SORT, "    # n2/3b: pieces packed in file order (no sort)\n")])),
        "n3": (GENUINE, (APP, []), (PLANNER, "partition_planner.py",
                                    [(CHARGE, "        total += piece[2]  # n3/3d: no open cost per piece\n")])),
        "n4": (GENUINE, (APP, [(READ_K,
                                '                    if k == 1:  # n4/3c: one DataFrame defined under S1, reused\n'
                                '                        read_once = reader(feed_schema).csv(files).select(\n'
                                '                            *feed_schema.fieldNames(), F.col("_metadata.file_name").alias("source_file"))\n'
                                '                    read_k = read_once\n')]),
               (PLANNER, "partition_planner.py", [])),
        "n5": (GENUINE, (APP, [(TZ_LINE, TZ_LINE + '        .config("spark.sql.files.maxPartitionNum", "2")  # n5\n')]),
               (PLANNER, "partition_planner.py", [])),
        "n6": (GENUINE, (APP, []), (PLANNER, "partition_planner.py",
                                    [(DIV, "max(open_cost, total / min_partitions)")])),
        "n7b": (GENUINE, (APP, []), (PLANNER, "partition_planner_renamed.py", [])),
        "n8": (CHECKER, (APP, [(HOOK, HOOK + '            records[2] = [r for r in records[2] if r.get("partition") != 4]'
                                             '  # n8 checker test\n')]), (PLANNER, "partition_planner.py", [])),
        "n9": (CHECKER, (APP, [(FETCH, FETCH + '                exec_doc = [exec_doc[0], dict(exec_doc[0], id="1")] if exec_doc else exec_doc'
                                               '  # n9 checker test\n')]), (PLANNER, "partition_planner.py", [])),
        "n10": (CHECKER, (APP, [(EXEC_URL,
                                 '            closed = socket.socket()  # n10 checker test: a port nothing listens on\n'
                                 '            closed.bind(("127.0.0.1", 0))\n'
                                 '            closed_port = closed.getsockname()[1]\n'
                                 '            closed.close()\n'
                                 '            exec_url = "http://127.0.0.1:%d/api/v1/applications/%s/executors" % (closed_port, app_id)\n')]),
                (PLANNER, "partition_planner.py", [])),
        "n11": (CHECKER, (APP, [(HOOK, HOOK + '            records[3] = [dict(r, rows=r["rows"] + 1) if r.get("partition") == 0 else r'
                                              ' for r in records[3]]  # n11 checker test\n')]),
                (PLANNER, "partition_planner.py", [])),
        "ex02-n1": (GENUINE, (STARTER_APP, []), (COLLEAGUE, "partition_planner_colleague.py",
                                                 [(CORES, "CORES = 2  # ex02 n1: the laptop's number instead\n")])),
        "ex02-n2": (GENUINE, (FIXED_APP, []), (FIXED, "partition_planner_fixed.py",
                                               [('    value = conf.get("spark.sql.files.minPartitionNum")\n'
                                                 '    if value is not None:\n'
                                                 '        return int(value)\n'
                                                 '    value = conf.get("spark.sql.leafNodeDefaultParallelism")\n'
                                                 '    if value is not None:\n'
                                                 '        return int(value)\n',
                                                 '    # ex02 n2: the settings are ignored\n')])),
        "ex02-n3": (GENUINE, (STARTER_APP, [(DP_LINE, DP_LINE +
                                             '        import partition_planner_colleague  # ex02 n3: CORES set through a module global\n'
                                             '        partition_planner_colleague.CORES = dp\n')]),
                    (COLLEAGUE, "partition_planner_colleague.py",
                     [(CORES, "CORES = None  # ex02 n3: set by the application\n")])),
    }


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def apply(src, edits, label):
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
        sys.stderr.write("usage: ch10_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_edits), planner = table[name]
    out_dir = os.path.join("labs", "ch10", "scratch", name)
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    before, after = apply(app_src, app_edits, name)
    app_out = os.path.join(out_dir, "healix_read_plan.py")
    sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), app_src, app_out))
    write(app_out, after)
    if planner:
        p_src, p_name, p_edits = planner
        before, after = apply(p_src, p_edits, name)
        p_out = os.path.join(out_dir, p_name)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), p_src, p_out))
        write(p_out, after)
    print("run: python %s [--empty | --mutation]" % app_out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
