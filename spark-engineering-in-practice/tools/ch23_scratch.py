"""Chapter 23 scratch copies (Section 23.6 3a-3g; ex01 n1-n4; ex02 n1-n3).

The verified files are never edited. Each variant is written to its own directory labs/ch23/scratch/<name>/
holding a copy of the application and of the module it imports (the application's PLANS_DIR points there).
Every scratch application writes only under output/ch23/scratch/<name>/<mode>/. Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1). The unified diff and the
SHA-256 of every written file are printed.

    python tools/ch23_scratch.py <variant>
    python labs/ch23/scratch/<variant>/healix_plans.py [--empty | --mutation] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch23")
APP, MOD = os.path.join(L, "healix_plans.py"), os.path.join(L, "plans.py")
EX02_APP, EX02_MOD = os.path.join(L, "ex02", "healix_plans.py"), os.path.join(L, "ex02", "plans.py")
DIR_REF = {APP: 'PLANS_DIR = os.path.join("labs", "ch23")\n',
           EX02_APP: 'PLANS_DIR = os.path.join("labs", "ch23", "ex02")\n'}
OUT_REF = {APP: 'OUTPUT_ROOT = os.path.join("output", "ch23")\n',
           EX02_APP: 'OUTPUT_ROOT = os.path.join("output", "ch23", "ex02")\n'}
W1 = '.partitionBy("report_date").parquet(layout_uri))\n'
REPART = 'layout_of(extract, clinics).repartition("report_date")'
HASHX = """    hash_exchanges = sum(1 for b in blocks if b["name"] == "Exchange"
                         and any(ln.startswith("Arguments: hashpartitioning(") for ln in b["lines"]))
"""
METRIC = """    if not isinstance(value, str) or not _INT.match(value):
        raise ValueError("metric value not an integer: %r" % (value,))
    return int(value.replace(",", ""))
"""
LOCAL = """            .withColumn("report_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone")))))
"""
WEEK = 'WEEK = ("2026-03-16", "2026-03-22")\n'
WHERE = """    return (df.where(F.col("report_date").between(F.lit(start).cast("date"), F.lit(end).cast("date")))
"""
SESSION = """             .config("spark.sql.shuffle.partitions", "4")
"""
P1_CSV = '            return (lay, weekly_report(with_report_date(extract, clinics), *WEEK),\n'
P1_LAYOUT = '                    weekly_report(lay.join(clinics, "facility_code"), *WEEK))\n'
STOP = '        if mode == "mutation" or stop:\n'
V0STOP = '        if v0:\n'
SQL = 'SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5\n'
EXPLAIN = '        texts = {"csv": run("P2", lambda: explain(report_csv)), "layout": run("P3", lambda: explain(report_layout))}\n'
EX02_LAYOUT = """    return extract.withColumn("report_date", F.to_date("scheduled_start_utc")).select(*FIELDS, "report_date")
"""
EX02_WITH = LOCAL


def variants():
    """name -> (what it shows, base application, app edits, base module, module edits)."""
    return {
        "3a": ("the whole month", APP, [], MOD, [(WEEK, 'WEEK = ("2026-03-01", "2026-03-31")  # 3a: the whole month\n')]),
        "3b": ("did_not_attend only, in both reports", APP, [], MOD, [(WHERE, WHERE.replace(
            'F.lit(end).cast("date")))', 'F.lit(end).cast("date"))\n'
            '                    & (F.col("status") == "did_not_attend"))  # 3b: one status'))]),
        "3c": ("broadcast off (V0's stop removed in this copy so that the plans and metrics can be read; V0 FAIL "
               "is expected)", APP,
               [(SESSION, SESSION + '             .config("spark.sql.autoBroadcastJoinThreshold", '
                                    '"-1")  # 3c: broadcast off\n'),
                (V0STOP, '        if v0 and False:  # 3c: V0 FAIL expected; the run continues\n')], MOD, []),
        "3d": ("the week as a UTC instant range on the extract, before the join (extract version only)", APP,
               [(P1_CSV, '            # 3d: the week as the UTC instant range of Section 23.5.4, on the extract, '
                         'before the join;\n'
                         '            # correct only if every clinic is in Sydney and Sydney is UTC+11 all week.\n'
                         '            week_utc = extract.where((F.col("scheduled_start_utc") >= F.lit("2026-03-15 '
                         '13:00:00").cast("timestamp"))\n'
                         '                                     & (F.col("scheduled_start_utc") < F.lit("2026-03-22 '
                         '13:00:00").cast("timestamp")))\n'
                         '            report_3d = (with_report_date(week_utc, clinics).groupBy(*REPORT_COLUMNS[:4])\n'
                         '                         .agg(F.count("*").alias("appointments")).select(*REPORT_COLUMNS))\n'
                         '            return (lay, report_3d,\n')], MOD, []),
        "3e": ("repartition(8) instead of repartition(report_date)", APP,
               [(REPART, 'layout_of(extract, clinics).repartition(8)')], MOD, []),
        "3f": ("mutation mode without the stop at F1", APP,
               [(STOP, '        if stop:  # 3f: mutation mode does not stop at F1\n'),
                (SQL, SQL + '# 3f: in mutation mode, judge against the normal-mode expectations\n'
                            'EXPECTED_REPORT["mutation"], LAYOUT_DATES["mutation"], EXPECTED_METRICS["mutation"] = (\n'
                            '    EXPECTED_REPORT["normal"], LAYOUT_DATES["normal"], EXPECTED_METRICS["normal"])\n')],
               MOD, []),
        "3g": ("the cost-mode plan of report_csv", APP,
               [(EXPLAIN, EXPLAIN + '        buf_cost = io.StringIO()\n'
                                    '        with contextlib.redirect_stdout(buf_cost):\n'
                                    '            report_csv.explain(mode="cost")  # 3g\n'
                                    '        print("== 3g: report_csv.explain(mode=cost) ==")\n'
                                    '        sys.stdout.write(buf_cost.getvalue())\n')], MOD, []),
        "n1": ("the layout written without partitionBy", APP,
               [(W1, '.parquet(layout_uri))  # n1: no partitionBy\n')], MOD, []),
        "n2": ("plan_facts counts every block whose name contains Exchange", APP, [], MOD,
               [(HASHX, '    hash_exchanges = sum(1 for b in blocks if "Exchange" in b["name"])  # n2\n')]),
        "n3": ("metric_int without the thousands comma", APP, [], MOD,
               [(METRIC, '    return int(value)  # n3: no thousands comma\n')]),
        "n4": ("with_report_date uses the UTC date", APP, [], MOD,
               [(LOCAL, '            .withColumn("report_date", F.to_date("scheduled_start_utc")))  # n4: the UTC date\n')]),
        "ex02-n1": ("the starter with the layout report's week widened by one day at each end", EX02_APP,
                    [(P1_LAYOUT, '                    weekly_report(lay.join(clinics, "facility_code"), "2026-03-15", '
                                 '"2026-03-23"))  # ex02 n1: widened\n')], EX02_MOD, []),
        "ex02-n2": ("the starter partitioned by the Sydney date without the join", EX02_APP, [], EX02_MOD,
                    [(EX02_LAYOUT, '    return extract.withColumn("report_date", F.to_date(F.from_utc_timestamp('
                                   '"scheduled_start_utc", "Australia/Sydney"))).select(*FIELDS, "report_date")  '
                                   '# ex02 n2\n')]),
        "ex02-n3": ("the starter with the extract report also on the UTC date", EX02_APP, [], EX02_MOD,
                    [(EX02_WITH, '            .withColumn("report_date", F.to_date("scheduled_start_utc")))  '
                                 '# ex02 n3: the UTC date here too\n')]),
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
        sys.stderr.write("usage: ch23_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    what, app, app_edits, mod, mod_edits = table[name]
    out_dir = os.path.join(L, "scratch", name)
    app_edits = [(OUT_REF[app], 'OUTPUT_ROOT = os.path.join("output", "ch23", "scratch", "%s")  # scratch\n' % name),
                 (DIR_REF[app], 'PLANS_DIR = os.path.join("labs", "ch23", "scratch", "%s")  # scratch copy\n' % name)
                 ] + app_edits
    results = [(app, "healix_plans.py") + apply_edits(app, app_edits, name),
               (mod, "plans.py") + apply_edits(mod, mod_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, what))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation] [--pause]" % os.path.join(out_dir, "healix_plans.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
