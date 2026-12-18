"""Chapter 22 scratch copies (ex01 n1-n5; ex02 n1-n3; Section 22.6 3b and 3d; Section 22.7).

The verified files are never edited. Each variant is written to its own directory labs/ch22/scratch/<name>/
holding a copy of the application and of the module it imports (the application's PIPELINE_DIR points there).
Every scratch application writes only under output/ch22/scratch/<dir>/<mode>/. Every change is an exact text
replacement that must match exactly once (otherwise the tool refuses, exit 1). The unified diff and the
SHA-256 of every written file are printed. 3b-again is 3b without the fault, writing to 3b's directory.

    python tools/ch22_scratch.py <variant>
    python labs/ch22/scratch/<variant>/healix_pipeline.py [--empty | --mutation | --drill <stage>] [--pause]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch22")
APP = os.path.join(L, "healix_pipeline.py")
MOD = os.path.join(L, "pipeline.py")
COLLEAGUE = os.path.join(L, "starter", "pipeline_colleague.py")
PIPE_REF = ('PIPELINE_DIR, PIPELINE_MODULE = os.path.join("labs", "ch22"), "pipeline"  # the module this '
            'application imports\n')
OUT_REF = 'OUTPUT_ROOT = os.path.join("output", "ch22")\n'
COMPARE = '                if gold_before >= 0:\n                    ok, res = act("A8",'
PRESENT = '                if present["rows"] > 0:\n'
STAGE_VERSION = '                sv_ = m["silver_version"]\n'
STAGE_WRITE = '                ok, err = act("A6", lambda: daily_summary(at("silver", sv_)).coalesce(1)'
ABANDON = '    out = []\n    for m in manifests:\n        if m.get("status") == "running":\n'
LOCAL_DATE = '    local_date = F.to_date(F.from_utc_timestamp("scheduled_start_utc", CLINIC_TZ))\n'
PLAN_DONE = ('        done = [m for m in mine if m.get("status") == "succeeded"]\n'
             '        if done:\n')
PLAN_ANY = ('        if mine:\n'
            '            plan.append((d, "SKIP", sorted(mine, key=lambda m: m["attempt"])[-1]["run_id"]))\n')
DROP_3B = ('                # 3b: the staged cell with the smallest (report_date, facility_code, status) dropped in '
           '2026-03-09-1 only\n'
           '                ok, err = act("A6", lambda: (lambda g: g.exceptAll(g.orderBy("report_date", '
           '"facility_code", "status").limit(1)) if rid == "2026-03-09-1" else g)(daily_summary(at("silver", '
           'sv_))).coalesce(1)')

GENUINE = "genuine run"


def variants():
    """name -> (kind, output directory, (app edits), (module source, module name, module edits))."""
    ref, colleague = (MOD, "pipeline.py", []), (COLLEAGUE, "pipeline_colleague.py", [])
    return {
        "n1": (GENUINE, "n1", [(COMPARE, COMPARE.replace("if gold_before >= 0:",
                                                         "if False:  # n1: A8 skipped, publish always"))], ref),
        "n2": (GENUINE, "n2", [(PRESENT, '                if False and present["rows"] > 0:  # n2: always append\n')],
               ref),
        "n3": (GENUINE, "n3", [(STAGE_VERSION, '                sv_ = s["start_version"]  # n3: the start version\n')],
               ref),
        "n4": (GENUINE, "n4", [], (MOD, "pipeline.py", [(ABANDON, "    return []  # n4: running manifests left as "
                                                                  "they are\n" + ABANDON)])),
        "n5": (GENUINE, "n5", [], (MOD, "pipeline.py", [(LOCAL_DATE, '    local_date = F.to_date("scheduled_start_utc")'
                                                                     '  # n5: the UTC date\n')])),
        "ex02-n1": (GENUINE + " (the starter, unchanged; the notebook copies a starter drill directory here and "
                              "deletes runs/2026-03-09-1.json)", "ex02-n1", [], colleague),
        "ex02-n2": (GENUINE, "ex02-n2", [], (COLLEAGUE, "pipeline_colleague.py", [(
            PLAN_ANY, '        if False:  # ex02 n2: never skip\n'
                      '            plan.append((d, "SKIP", sorted(mine, key=lambda m: m["attempt"])[-1]["run_id"]))\n')])),
        "ex02-n3": (GENUINE, "ex02-n3", [], (COLLEAGUE, "pipeline_colleague.py", [(
            PLAN_ANY, '        latest = sorted(mine, key=lambda m: m["attempt"])[-1] if mine else None\n'
                      '        if latest is not None and latest.get("status") != "failed":  # ex02 n3\n'
                      '            plan.append((d, "SKIP", latest["run_id"]))\n')])),
        "3b": ("Section 22.6 3b fault", "3b", [(STAGE_WRITE, DROP_3B)], ref),
        "3b-again": ("Section 22.6 3b, the fault removed, on 3b's directory", "3b", [], ref),
        "3d": ("Section 22.6 3d writer (the reader is tools/ch22_reader.py)", "3d", [], ref),
        "see": ("the reference, unchanged, on a fresh directory for the W2-CH22-B3 --pause capture", "see", [], ref),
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
        sys.stderr.write("usage: ch22_scratch.py <%s>\n" % "|".join(sorted(table)))
        return 2
    name = argv[0]
    kind, out_name, app_edits, (m_src, m_name, m_edits) = table[name]
    out_dir = os.path.join(L, "scratch", name)
    mod_name = m_name[:-3]
    app_edits = [(OUT_REF, 'OUTPUT_ROOT = os.path.join("output", "ch22", "scratch", "%s")  # scratch\n' % out_name),
                 (PIPE_REF, 'PIPELINE_DIR, PIPELINE_MODULE = os.path.join("labs", "ch22", "scratch", "%s"), '
                            '"%s"  # scratch copy\n' % (name, mod_name))] + app_edits
    results = [(APP, "healix_pipeline.py") + apply_edits(APP, app_edits, name),
               (m_src, m_name) + apply_edits(m_src, m_edits, name)]  # refuse before anything is written
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.endswith(".py"):
            os.remove(os.path.join(out_dir, f))
    print("variant %s: %s" % (name, kind))
    for src, fname, before, after in results:
        out = os.path.join(out_dir, fname)
        sys.stdout.writelines(difflib.unified_diff(before.splitlines(True), after.splitlines(True), src, out))
        write(out, after)
    print("run: python %s [--empty | --mutation | --drill <stage>] [--pause]"
          % os.path.join(out_dir, "healix_pipeline.py"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
