"""Chapter 14 scratch copies (Section 14.6 3a and 3d; ex02 n1-n3; 3b and 3c are separate scripts).

The verified files are never edited. Each variant is written to its own
directory labs/ch14/scratch/<name>/ holding a copy of the application and of
the joins module it imports (the directory of the application comes first on
sys.path; the Chapter 11 reader and Chapter 12 derive are imported unchanged
from labs/ch11 and labs/ch12). Every change is an exact text replacement that
must match exactly once (otherwise the tool refuses, exit 1). The unified diff
and the SHA-256 of every written file are printed.

Genuine runs: 3a, 3d (from the reference enrich.py), ex02-n1..n3 (from the
colleague's enrich_colleague.py, written as enrich_fixed.py beside the fixed
application copy).

    python tools/ch14_scratch.py <variant>
    python labs/ch14/scratch/<variant>/healix_charges_enrich[_fixed].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch14")
APP = os.path.join(L, "healix_charges_enrich.py")
ENRICH = os.path.join(L, "enrich.py")
COLLEAGUE = os.path.join(L, "starter", "enrich_colleague.py")
FIXED_APP = os.path.join(L, "healix_charges_enrich_fixed.py")

JOINS = ('              .join(clinics, on="facility_key", how="left")\n'
         '              .join(payers, on="payer", how="left"))\n')
SELECT = "    return joined.select(*DERIVED_COLUMNS, *LOOKUP_COLUMNS)\n"
RAW = '              .join(clinics, derived.facility_code == clinics.facility_key, "left")\n'
NAMES = '        "facility_name", "timezone", "payer_name", "funding",\n'

GENUINE = "genuine run"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_charges_enrich.py", [])
    fixed_app = (FIXED_APP, "healix_charges_enrich_fixed.py", [])
    return {
        "3a": (GENUINE, app, (ENRICH, "enrich.py",
                              [(JOINS, '              .join(clinics, on="facility_key", how="inner")  # 3a\n'
                                       '              .join(payers, on="payer", how="inner"))  # 3a\n')])),
        "3d": (GENUINE, app, (ENRICH, "enrich.py", [(SELECT, "    return joined  # 3d: no final select\n")])),
        "ex02-n1": (GENUINE, fixed_app, (COLLEAGUE, "enrich_fixed.py",
                                         [(RAW, '              .join(clinics, derived.facility_code == '
                                                'clinics.facility_key, "inner")  # ex02 n1\n')])),
        "ex02-n2": (GENUINE, fixed_app, (COLLEAGUE, "enrich_fixed.py",
                                         [(NAMES, '        F.coalesce(F.col("facility_name"), F.lit("unknown"))'
                                                  '.alias("facility_name"),  # ex02 n2\n'
                                                  '        "timezone", "payer_name", "funding",\n')])),
        "ex02-n3": (GENUINE, fixed_app, (COLLEAGUE, "enrich_fixed.py",
                                         [(RAW, '              .join(clinics, F.upper(F.trim(derived.facility_code))'
                                                ' == clinics.facility_key, "left")  # ex02 n3\n')])),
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
        sys.stderr.write("usage: ch14_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, (app_src, app_name, app_edits), (m_src, m_name, m_edits) = table[name]
    out_dir = os.path.join(L, "scratch", name)
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith((".py", ".csv")):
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
