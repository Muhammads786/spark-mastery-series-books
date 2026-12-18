"""Chapter 18 scratch copies (Section 18.6 3a, 3d, 3e and 3f; ex01 n1-n8; 3b, 3c and 3g are the separate
script labs/ch18/parity_scratch.py; ex02 has no wrong-fix variants in spec v1).

The verified files are never edited. Each variant is written to its own
directory labs/ch18/scratch/<name>/ holding a copy of the application and of
the parity module it imports (the directory of the application comes first on
sys.path; the Chapter 17 module is imported unchanged from labs/ch17). Every
change is an exact text replacement that must match exactly once (otherwise the
tool refuses, exit 1). The unified diff and the SHA-256 of every written file are
printed.

Genuine runs: 3a, 3d, 3e (an application-copy edit: LAST), 3f and ex01 n1-n8 (n8
edits the DataFrame side, n6 both sides, the others REPORT_SQL), all from the
reference parity.py.

    python tools/ch18_scratch.py <variant>
    python labs/ch18/scratch/<variant>/healix_parity.py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch18")
APP = os.path.join(L, "healix_parity.py")
PARITY = os.path.join(L, "parity.py")

Q_COALESCE = "       coalesce(q.quarantined, 0)                   AS quarantined\n"
DF_COALESCE = '            .withColumn("quarantined", F.coalesce(F.col("quarantined"), F.lit(0).cast("bigint")))\n'
DF_SELECT = "            .select(*REPORT_COLS))\n"
LAST = "LAST = date(2026, 5, 10)\n"
RULE2 = "           WHEN exists(items, x -> x.unit_fee IS NULL)         THEN 'item_missing_fee'\n"
KEPT = "  SELECT * FROM docs WHERE reason IS NULL\n"
Q_JOIN = "LEFT JOIN q_day q ON"
L_CAST = "         sum(CAST(item.qty * item.unit_fee AS DECIMAL(9,2))) AS billed\n"
V_FROM = "  FROM kept\n  GROUP BY facility_code, visit_date\n"
CANCELLED = "         count(CASE WHEN status = 'cancelled' THEN 1 END)   AS cancelled,\n"
DF_WEEK = '            .filter(F.col("visit_date").between(first, last))\n'

GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_parity.py", [])
    return {
        "3a": (GENUINE, app, (PARITY, "parity.py",
                              [(Q_COALESCE, "       q.quarantined                                AS quarantined  -- 3a\n")])),
        "3d": (GENUINE, app, (PARITY, "parity.py",
                              [(Q_COALESCE, Q_COALESCE.replace("AS quarantined\n", "AS quarantined,\n") +
                                "       coalesce(l.billed, CAST(0 AS DECIMAL(19,2))) / 1000.0 AS billed_k  -- 3d\n"),
                               (DF_SELECT, '            .select(*REPORT_COLS, (F.col("billed") / 1000.0).alias("billed_k")))'
                                           '  # 3d\n')])),
        "3e": (GENUINE, (APP, "healix_parity.py", [(LAST, "LAST = date(2026, 5, 6)  # 3e\n")]),
               (PARITY, "parity.py", [])),
        "3f": (GENUINE, app, (PARITY, "parity.py",
                              [(RULE2, "           WHEN exists(items, x -> x.unit_fee = NULL)          THEN "
                                       "'item_missing_fee'  -- 3f\n")])),
        "n1": (GENUINE, app, (PARITY, "parity.py", [(KEPT, "  SELECT * FROM docs WHERE reason = NULL  -- n1\n")])),
        "n2": (GENUINE, app, (PARITY, "parity.py", [(Q_JOIN, "JOIN q_day q ON")])),
        "n3": (GENUINE, app, (PARITY, "parity.py",
                              [(L_CAST, "         sum(item.qty * item.unit_fee)                       AS billed  -- n3\n")])),
        "n4": (GENUINE, app, (PARITY, "parity.py",
                              [(V_FROM, "  FROM kept\n  LATERAL VIEW explode(kept.items) t AS item  -- n4: visits from lines\n"
                                        "  GROUP BY facility_code, visit_date\n")])),
        "n5": (GENUINE, app, (PARITY, "parity.py",
                              [(CANCELLED, "         count(status = 'cancelled')                        AS cancelled,  -- n5\n")])),
        "n6": (GENUINE, app, (PARITY, "parity.py",
                              [(Q_COALESCE, "       q.quarantined                                AS quarantined  -- n6\n"),
                               (DF_COALESCE, "            # n6: no coalesce on quarantined\n")])),
        "n7": (GENUINE, app, (PARITY, "parity.py",
                              [(V_FROM, "  FROM docs  -- n7\n  GROUP BY facility_code, visit_date\n")])),
        "n8": (GENUINE, app, (PARITY, "parity.py",
                              [(DF_WEEK, '            .filter((F.col("visit_date") >= first) & (F.col("visit_date") < last))'
                                         '  # n8\n')])),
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
        sys.stderr.write("usage: ch18_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_name, app_edits), (m_src, m_name, m_edits) = table[name]
    out_dir = os.path.join(L, "scratch", name)
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith((".py", ".jsonl")):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    for src, fname, edits in ((app_src, app_name, app_edits), (m_src, m_name, m_edits)):
        before, after = apply(src, edits, name)
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation]" % os.path.join(out_dir, app_name))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
