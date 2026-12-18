"""Chapter 17 scratch copies (Section 17.6 3b and 3d; ex01 n3-n8; ex02 n1-n4; 3a, 3c and 3e-3g are the
separate script labs/ch17/nested_scratch.py).

The verified files are never edited. Each variant is written to its own
directory labs/ch17/scratch/<name>/ holding a copy of the application and of
the documents module it imports (the directory of the application comes first on
sys.path). Every change is an exact text replacement that must match exactly once
(otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every
written file are printed.

Genuine runs: 3b (= ex01 n1), 3d (= ex01 n2), ex01 n3-n8 (from the reference
documents.py; n4 edits the application copy), ex02-n1..n4 (from the colleague's
documents_colleague.py, written as documents_fixed.py beside the fixed application
copy). n3 and n8 are recorded beyond the checks the spec names (RA-4, RA-7).

    python tools/ch17_scratch.py <variant>
    python labs/ch17/scratch/<variant>/healix_documents[_fixed].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch17")
APP = os.path.join(L, "healix_documents.py")
DOCS = os.path.join(L, "documents.py")
COLLEAGUE = os.path.join(L, "starter", "documents_colleague.py")
FIXED_APP = os.path.join(L, "healix_documents_fixed.py")

EXPLODE = '    return (kept.select("visit_id", "facility_code", "visit_date", F.explode("items").alias("item"))\n'
RULE1 = '    reason = (F.when(F.col("items").isNull(), "missing_items")\n'
READER = '    return spark.read.schema(DOC_SCHEMA).option("mode", "FAILFAST").json(path)\n'
LINES_CALL = '                ln = lines(kept)\n'
RULE2 = '              .when(F.exists("items", lambda x: x["unit_fee"].isNull()), "item_missing_fee")\n'
CAST = '(F.col("item.qty") * F.col("item.unit_fee")).cast("decimal(9,2)").alias("line_amount")))\n'
DAILY_REF = """    v_day = visits_df.groupBy("facility_code", "visit_date").agg(
        F.count("*").alias("visits"),
        F.count(F.when(F.col("status") == "cancelled", 1)).alias("cancelled"),
        F.sum("item_count").alias("lines"))
    l_day = lines_df.groupBy("facility_code", "visit_date").agg(F.sum("line_amount").alias("billed"))
    per_day = v_day.join(l_day, ["facility_code", "visit_date"], "left")
"""
DAILY_N7 = """    joined = visits_df.join(lines_df, ["visit_id", "facility_code", "visit_date"], "left")  # n7: join first
    per_day = joined.groupBy("facility_code", "visit_date").agg(
        F.count("*").alias("visits"),
        F.count(F.when(F.col("status") == "cancelled", 1)).alias("cancelled"),
        F.sum("item_count").alias("lines"),
        F.sum("line_amount").alias("billed"))
"""
PATIENT = 'F.col("patient.patient_id").alias("patient_id"), F.col("patient.postcode").alias("postcode"),\n'
ENRICH = '    enriched = lines_df.join(visits_df.select("visit_id", "status"), "visit_id")\n'
FROM_VISITS = ('    enriched = visits_df.join(lines_df.drop("facility_code", "visit_date"), "visit_id", "left")'
               '  # ex02 %s: start from the visits\n')
COUNT_LINES = '        F.count("*").alias("lines"),\n'

GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_documents.py", [])
    fixed_app = (FIXED_APP, "healix_documents_fixed.py", [])
    return {
        "3b": (GENUINE, app, (DOCS, "documents.py",
                              [(EXPLODE, EXPLODE.replace("F.explode(", "F.explode_outer(").rstrip("\n")
                                + "  # 3b\n")])),
        "3d": (GENUINE, app, (DOCS, "documents.py",
                              [(RULE1, '    reason = (F.when(F.size("items") == 0, "missing_items")  # 3d\n')])),
        "n3": (GENUINE, app, (DOCS, "documents.py",
                              [(READER, '    return spark.read.option("mode", "FAILFAST").json(path)  # n3: no schema\n')])),
        "n4": (GENUINE, (APP, "healix_documents.py",
                         [(LINES_CALL, '                ln = lines(raw)  # n4: before the quarantine\n')]),
               (DOCS, "documents.py", [])),
        "n5": (GENUINE, app, (DOCS, "documents.py",
                              [(RULE2, RULE2.replace('x["unit_fee"].isNull()', 'x["unit_fee"] == None')
                                .rstrip("\n") + "  # noqa: E711  n5\n")])),
        "n6": (GENUINE, app, (DOCS, "documents.py",
                              [(CAST, '(F.col("item.qty") * F.col("item.unit_fee")).alias("line_amount")))  # n6\n')])),
        "n7": (GENUINE, app, (DOCS, "documents.py", [(DAILY_REF, DAILY_N7)])),
        "n8": (GENUINE, app, (DOCS, "documents.py", [(PATIENT, 'F.col("patient_id").alias("patient_id"), F.col("patient.postcode").alias("postcode"),  # n8\n')])),
        "ex02-n1": (GENUINE, fixed_app, (COLLEAGUE, "documents_fixed.py",
                                         [(ENRICH, ENRICH.replace('"visit_id")\n', '"visit_id", "left")  # ex02 n1\n'))])),
        "ex02-n2": (GENUINE, fixed_app, (COLLEAGUE, "documents_fixed.py", [(ENRICH, FROM_VISITS % "n2")])),
        "ex02-n3": (GENUINE, fixed_app, (COLLEAGUE, "documents_fixed.py",
                                         [(ENRICH, FROM_VISITS % "n3"),
                                          (COUNT_LINES, '        F.count("line_no").alias("lines"),  # ex02 n3\n')])),
        "ex02-n4": (GENUINE, fixed_app, (COLLEAGUE, "documents_fixed.py",
                                         [(EXPLODE, EXPLODE.replace("F.explode(", "F.explode_outer(").rstrip("\n")
                                           + "  # ex02 n4\n")])),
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
        sys.stderr.write("usage: ch17_scratch.py <%s>\n" % "|".join(sorted(table)))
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
