"""Chapter 16 scratch copies (Section 16.6 3b-3f and the 3d recorded variant; ex01 n6-n8; ex02 n1-n4;
3a and 3g are the separate script labs/ch16/null_scratch.py).

The verified files are never edited. Each variant is written to its own
directory labs/ch16/scratch/<name>/ holding a copy of the application and of
the sessions module it imports (the directory of the application comes first on
sys.path; the Chapter 11 count_records is imported unchanged from labs/ch11).
Every change is an exact text replacement that must match exactly once
(otherwise the tool refuses, exit 1). The unified diff and the SHA-256 of every
written file are printed.

Genuine runs: 3b-3f (= ex01 n1-n5), ex01 n6-n8 (from the reference sessions.py),
ex02-n1..n4 (from the colleague's sessions_colleague.py, written as
sessions_fixed.py beside the fixed application copy). Recorded only:
3d-no-stop (3d with the V0 stop removed, to show the double shift; never checked).

    python tools/ch16_scratch.py <variant>
    python labs/ch16/scratch/<variant>/healix_sessions[_fixed].py [--empty | --mutation]
"""
import difflib
import hashlib
import os
import sys

L = os.path.join("labs", "ch16")
APP = os.path.join(L, "healix_sessions.py")
SESSIONS = os.path.join(L, "sessions.py")
COLLEAGUE = os.path.join(L, "starter", "sessions_colleague.py")
FIXED_APP = os.path.join(L, "healix_sessions_fixed.py")

JOIN = '    joined = parsed.join(facilities, on="facility_code", how="left")\n'
LOCAL_DATE = '            .withColumn("local_date", F.to_date(F.col("local_start")))\n'
SESSION_TZ = '        .config("spark.sql.session.timeZone", "UTC")\n'
V0_STOP = '        if checks.status("V0") == "FAIL":\n            stopped = "stopped at V0"\n'
TZ = '    tz = F.coalesce(F.col("timezone"), F.lit(TELEHEALTH_ZONE))\n'
TZ_COL = '    tz = F.lit("Australia/Sydney")\n'
DURATION = ('            .withColumn("duration_min", F.expr("(unix_seconds(ended_utc) - unix_seconds(started_utc)) '
            'div 60"))\n')
PARSE = ('            .withColumn("started_utc", F.try_to_timestamp(F.col("started_at"), F.lit(PATTERN)))\n'
         '            .withColumn("ended_utc", F.try_to_timestamp(F.col("ended_at"), F.lit(PATTERN))))\n')
REPORT_KEY = '    return (kept\n            .withColumn("report_key"'
RULE3 = '              .when(F.col("facility_code").isNotNull() & F.col("timezone").isNull(), "unknown_facility")\n'

GENUINE = "genuine run"
RECORDED = "recorded only (never checked)"


def variants():
    """name -> (kind, (app source, app name, app edits), (module source, module name, module edits))."""
    app = (APP, "healix_sessions.py", [])
    fixed_app = (FIXED_APP, "healix_sessions_fixed.py", [])
    sydney_app = (APP, "healix_sessions.py",
                  [(SESSION_TZ, '        .config("spark.sql.session.timeZone", "Australia/Sydney")  # 3d\n')])
    return {
        "3b": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(JOIN, JOIN.replace('how="left")', 'how="inner")  # 3b'))])),
        "3c": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(LOCAL_DATE, '            .withColumn("local_date", F.to_date(F.col("started_utc")))'
                                            '  # 3c: the UTC date\n')])),
        "3d": (GENUINE, sydney_app, (SESSIONS, "sessions.py", [])),
        "3d-no-stop": (RECORDED, (APP, "healix_sessions.py", sydney_app[2] + [
            (V0_STOP, '        if False:  # 3d recorded variant: the V0 stop removed\n'
                      '            stopped = "stopped at V0"\n')]), (SESSIONS, "sessions.py", [])),
        "3e": (GENUINE, app, (SESSIONS, "sessions.py", [(TZ, '    tz = F.lit("+11:00")  # 3e: a fixed offset\n')])),
        "3f": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(DURATION, '            .withColumn("local_end", F.from_utc_timestamp(F.col("ended_utc"), '
                                          'tz))  # 3f\n'
                                          '            .withColumn("duration_min", F.expr("(unix_seconds(local_end) - '
                                          'unix_seconds(local_start)) div 60"))  # 3f: wall clock\n')])),
        "n6": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(PARSE, PARSE.replace("F.try_to_timestamp(", "F.to_timestamp(")
                                .replace("F.lit(PATTERN)", "PATTERN")
                                .replace("PATTERN))\n            .withColumn(\"ended_utc\"",
                                         "PATTERN))  # n6\n            .withColumn(\"ended_utc\""))])),
        "n7": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(REPORT_KEY, '    return (kept\n'
                                            '            .withColumn("ended_utc", F.coalesce(F.col("ended_utc"), '
                                            'F.col("started_utc")))  # n7\n'
                                            '            .withColumn("report_key"')])),
        "n8": (GENUINE, app, (SESSIONS, "sessions.py",
                              [(RULE3, '              .when(F.col("timezone").isNull(), "unknown_facility")  # n8\n')])),
        "ex02-n1": (GENUINE, fixed_app, (COLLEAGUE, "sessions_fixed.py",
                                         [(TZ_COL, '    tz = (F.when(F.col("facility_code") == "HX-BNE", '
                                                   'F.lit("Australia/Brisbane"))  # ex02 n1\n'
                                                   '          .otherwise(F.lit("Australia/Sydney")))\n')])),
        "ex02-n2": (GENUINE, fixed_app, (COLLEAGUE, "sessions_fixed.py",
                                         [(TZ_COL, '    tz = (F.when(F.col("facility_code") == "HX-BNE", '
                                                   'F.lit("+10:00"))  # ex02 n2\n'
                                                   '          .otherwise(F.lit("Australia/Sydney")))\n')])),
        "ex02-n3": (GENUINE, fixed_app, (COLLEAGUE, "sessions_fixed.py",
                                         [(TZ_COL, '    tz = F.lit("+11:00")  # ex02 n3\n')])),
        "ex02-n4": (GENUINE, (FIXED_APP, "healix_sessions_fixed.py",
                              [(SESSION_TZ, '        .config("spark.sql.session.timeZone", "Australia/Brisbane")  '
                                            '# ex02 n4\n')]),
                    (COLLEAGUE, "sessions_fixed.py",
                     [(LOCAL_DATE, '            .withColumn("local_date", F.to_date(F.col("started_utc")))  '
                                   '# ex02 n4\n')])),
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
        sys.stderr.write("usage: ch16_scratch.py <%s>\n" % "|".join(sorted(table)))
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
