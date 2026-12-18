"""Chapter 34 verification application (Section 34.4.2): the weekly pack, proved on a held-out week.

    python labs/ch34/verify_capstone.py [--empty | --mutation]
Order: G0, V0, R1, B1, B2, B3, M1, P1, Z1, H1, X1, T1, C1, D1, I1, U1. Exit 0 OK (mutation: after MUTATION OK),
1 failed, 2 bad arguments, 3 inconclusive. Every judged run is the job as a separate process (sys.executable, workspace
root, TZ=Australia/Sydney). One Spark session of its own, for V0, the read-backs and the zone probe.
Colab baseline (D-144, PA-11): V0 checks Python 3.13.x (the exact patch is printed), PySpark 4.1.1 and Java 21.
The holdout week's expected values are held here and never printed; durations are recorded only, never judged.
"""
import contextlib
import hashlib
import importlib.metadata as md
import importlib.util
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
from decimal import Decimal

PYTHON_SERIES = "3.13"
LAB = pathlib.Path("labs/ch34")
JOB, TESTS, CLAIMS, DEFENCE, DEFECTS = LAB / "capstone.py", LAB / "tests", LAB / "claims.json", LAB / "DEFENCE.md", LAB / "defects.py"
DATA = "data/healix/ch34"
FAC = "data/healix/ch16/facilities.csv"
USAGE = "usage: python labs/ch34/verify_capstone.py [--empty | --mutation]"
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
PRACTICE_FILES = [
    ("extract-2026-03-29.csv", 175, "ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd"),
    ("extract-2026-03-30.csv", 27, "c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7"),
    ("extract-2026-03-31.csv", 34, "4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"),
    ("extract-2026-04-01.csv", 29, "93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513"),
    ("extract-2026-04-02.csv", 33, "0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4"),
    ("extract-2026-04-03.csv", 29, "5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147"),
    ("extract-2026-04-04.csv", 33, "6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c"),
    ("extract-2026-04-05.csv", 22, "608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22")]
HOLDOUT_FILES = [
    ("extract-2026-04-05.csv", 147, "e399c6b1848987ad893eda1768335a4203022fe5bafaccc84e37bd884ad7fa72"),
    ("extract-2026-04-06.csv", 23, "a9689885151d4e7dee541d208cd81c3c9b4288f2d9eb914d504ce70c1e434480"),
    ("extract-2026-04-07.csv", 25, "b4c5c963046880ec3d4a93179786e4d7d3ac85a9be90378eabe2fcebcdf79de2"),
    ("extract-2026-04-08.csv", 26, "9ae0b280574bf965f1638ff86bb938662c76aecf1612d75a2ff82c767f543575"),
    ("extract-2026-04-09.csv", 24, "ccfe94629d48b3771fbffe866e54c8253901f34e3d9fc237ac1e073c04fdad12"),
    ("extract-2026-04-10.csv", 24, "e2e8deb2a07887790f0724877652e190c888756bb592136eafdcd11f415b296b"),
    ("extract-2026-04-11.csv", 26, "f9ff73524d186cba74dd00c3823a952c5b03fec0cb9958e96cc4d04d90f1506c"),
    ("extract-2026-04-12.csv", 17, "786e861fe0290c08e80967cef9d9c4b0bb928d2a501bb3e3727f13e7d3ad3f88")]
FILES = {}
for _n, _l, _h in PRACTICE_FILES:
    FILES["%s/practice/%s" % (DATA, _n)] = (_l, _h)
for _n, _l, _h in HOLDOUT_FILES:
    FILES["%s/holdout/%s" % (DATA, _n)] = (_l, _h)
FILES[DATA + "/practice-mutation/extract-2026-04-02.csv"] = (34, "32a44215022f286f4a634644b4b016606c24f47c7948d7fa1c817f5311410697")
FILES[DATA + "/extract-empty.csv"] = (0, "9a88c4c80c9d24591d08a52d0b96c4c2553f3f8c65427ea9a00abbf077d770e0")
FILES[FAC] = (4, "1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645")
PRACTICE = sorted("%s/practice/%s" % (DATA, n) for n, _, _ in PRACTICE_FILES)
HOLDOUT = sorted("%s/holdout/%s" % (DATA, n) for n, _, _ in HOLDOUT_FILES)
MUTATION = [p for p in PRACTICE if not p.endswith("2026-04-02.csv")] + [DATA + "/practice-mutation/extract-2026-04-02.csv"]
EMPTY = [DATA + "/extract-empty.csv"]
MODE_INPUTS = {"normal": PRACTICE, "empty": EMPTY, "mutation": sorted(MUTATION, key=os.path.basename)}
EXPECT = {
    "normal": {
        "lines": ["INPUT 8 files; 382 lines; 6 quarantined; 40 duplicates; 165 superseded",
                  "WEEK 2026-03-30..2026-04-05 170 appointments; 1 outside the week"],
        "manifest": "1530d1fc922d5f1ee2e11d981394418292486819d9a49bcc8c3e95c810a6ed65", "bytes": 1640,
        "weekly_summary": "40116b5b62508b1c70553a6e50f6218c474954a81e90491a7b9b89f56d6d6d87",
        "clinic_week": "ee5c42c16173e3daf00ebc32fcb57a06d750febd155deebb47db315665eed5d0",
        "quarantine": "227133552b208dbd3f41e9263cd6b1ffbc760201ac00cd57010c2dcc9ca377d3", "quarantine_rows": 6},
    "empty": {
        "lines": ["INPUT 1 files; 0 lines; 0 quarantined; 0 duplicates; 0 superseded",
                  "WEEK 2026-03-30..2026-04-05 0 appointments; 0 outside the week"],
        "manifest": "33497dcbac2dc792923eb50c2e4c14aae2da83a6e648fa9efa29ed929bd73aab", "bytes": 779,
        "weekly_summary": "65cb5e21284d850f8efca542685217f0f88961d08952c69bfafd14b15012b5b6",
        "clinic_week": "93e9c33e7b9a8a220c95b7c3a656b4efc042ab932f7944186f3713156f1a689a",
        "quarantine": "2366be8a78138fb1adefb69e61efb541c8aec376b5ca9c93875d491593988bdd", "quarantine_rows": 0}}
MUTATION_LINE = ("CONTRACT FAILED: extract-2026-04-02.csv:35 A34-0049 sequence 200049 differs in [status] "
                 "from extract-2026-04-01.csv:5")
# Held (never printed): the holdout week.
HOLD_LINES = ["INPUT 8 files; 312 lines; 4 quarantined; 27 duplicates; 138 superseded",
              "WEEK 2026-04-06..2026-04-12 142 appointments; 1 outside the week"]
HOLD_MANIFEST = "e389097590583382ca79b4e38c388ac16ec935bb5c7fb3c5719d59f5b94032bd"
ZPROBE = [("Z-01", "HX-CBD", "2026-10-03T13:30:00Z", "2026-10-03"), ("Z-02", "HX-CBD", "2026-10-04T13:30:00Z", "2026-10-05"),
          ("Z-03", "HX-BNE", "2026-10-04T13:30:00Z", "2026-10-04"), ("Z-04", "HX-PAR", "2026-12-31T13:00:00Z", "2027-01-01"),
          ("Z-05", "HX-BLK", "2026-06-30T14:00:00Z", "2026-07-01"), ("Z-06", "HX-BNE", "2026-12-31T13:59:59Z", "2026-12-31")]
CLAIM_KEYS = ["appointments", "attended", "cancelled", "did_not_attend", "dna_rate_pct", "duplicates", "outcome_not_recorded",
              "outside_week", "pack", "quarantined", "rescheduled", "superseded"]
HEADINGS = ["## The answer", "## How I know the numbers are right", "## What the pack does not say",
            "## Where it would break", "## What I would change next"]
MUST_HAVE = ["quarantined", "superseded", "outside the week", "Australia/Brisbane", "daylight saving"]
BANNED = ["fast", "faster", "quick", "quickly", "slow", "slower", "speed", "seconds"]
THREE = re.compile(r"^PUBLISHED pack-([0-9a-f]{12}) sha256=([0-9a-f]{64})$")


class Checks:
    def __init__(self):
        self.result, self.reasons = {}, {}

    def fail(self, check, reason):
        print("FAIL: %s" % reason)
        self.reasons.setdefault(check, []).append(reason)

    def close(self, check, inconclusive=None, note=""):
        if self.reasons.get(check):
            self.result[check] = "FAIL"
            print("%s FAIL" % check)
        elif inconclusive:
            self.result[check] = "INCONCLUSIVE"
            print("%s INCONCLUSIVE: %s" % (check, inconclusive))
        else:
            self.result[check] = "PASS"
            print("%s PASS%s" % (check, note))
        return self.result[check]


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def sha_file(p):
    return sha_bytes(pathlib.Path(p).read_bytes())


def data_lines(p):
    return pathlib.Path(p).read_bytes().count(b"\n") - 1


def run_job(extracts, week, out, label, defect=None, runs=None):
    argv = [sys.executable]
    if defect:
        argv += [str(DEFECTS), defect]
    argv += [str(JOB), "--week-start", week, "--facilities", FAC, "--out", str(out)] + list(extracts)
    return run(argv, label, runs)


def run(argv, label, runs):
    env = dict(os.environ, TZ="Australia/Sydney")
    t0 = time.time()
    p = subprocess.run(argv, capture_output=True, text=True, env=env)
    r = {"label": label, "exit": p.returncode, "out": p.stdout, "err": p.stderr, "dur": time.time() - t0,
         "lines": p.stdout.splitlines()}
    runs.append(r)
    last = r["lines"][-1] if r["lines"] else "-"
    print("RUN %s exit=%d%s" % (label, p.returncode, "" if label == "holdout" else " " + last))
    return r


def canon_weekly(rows):
    return "local_date,facility_code,status,appointments\n" + "".join(
        "%s,%s,%s,%d\n" % (r["local_date"].isoformat(), r["facility_code"], r["status"], r["appointments"])
        for r in sorted(rows, key=lambda r: (r["local_date"], r["facility_code"], r["status"])))


def canon_clinic(rows):
    out = "facility_code,facility_name,scheduled,attended,did_not_attend,cancelled,rescheduled,booked,patients,dna_rate_pct\n"
    for r in sorted(rows, key=lambda r: r["facility_code"]):
        rate = "" if r["dna_rate_pct"] is None else str(r["dna_rate_pct"])
        out += ",".join([r["facility_code"], r["facility_name"]] + [str(r[c]) for c in (
            "scheduled", "attended", "did_not_attend", "cancelled", "rescheduled", "booked", "patients")] + [rate]) + "\n"
    return out


def canon_quarantine(rows):
    return "file,line,reason,text\n" + "".join("%s,%d,%s,%s\n" % (r["file"], r["line"], r["reason"], r["text"])
                                                 for r in sorted(rows, key=lambda r: (r["file"], r["line"])))


def pack_of(out):
    cur = pathlib.Path(out) / "CURRENT"
    if not cur.is_file():
        return None
    name = cur.read_text().strip()
    return pathlib.Path(out) / name if (pathlib.Path(out) / name).is_dir() else None


def readback(spark, out):
    pack = pack_of(out)
    if pack is None:
        return None
    rb = {"pack": pack.name}
    w = spark.read.parquet(str(pack / "weekly_summary"))
    c = spark.read.parquet(str(pack / "clinic_week"))
    q = spark.read.parquet(str(pack / "quarantine"))
    rb["w_rows"], rb["c_rows"], rb["q_rows"] = w.count(), c.count(), q.count()
    rb["w_text"] = canon_weekly(w.collect())
    rb["c_text"], rb["c_types"] = canon_clinic(c.collect()), dict(c.dtypes)
    rb["q_text"] = canon_quarantine(q.collect())
    rb["c_rows_list"] = c.collect()
    rb["manifest"] = (pack / "run-manifest.json").read_bytes()
    rb["files"] = sorted(str(p.relative_to(pack)) for p in pack.rglob("*") if p.is_file())
    return rb


def snapshot(root, skip):
    snap = {}
    root = pathlib.Path(root)
    if not root.exists():
        return snap
    for p in sorted(root.rglob("*")):
        if p.is_file() and skip not in p.parents:
            s = p.stat()
            snap[str(p)] = (s.st_size, s.st_mtime_ns)
    return snap


def tree(path):
    return snapshot(path, pathlib.Path("/nonexistent"))


def pytest_counts(text):
    counts = {k: 0 for k in ("passed", "failed", "skipped", "error", "errors", "xfailed", "xpassed")}
    for n, k in re.findall(r"(\d+) (passed|failed|skipped|errors?|xfailed|xpassed)", text.splitlines()[-1] if text.strip() else ""):
        counts[k] += int(n)
    counts["error"] += counts.pop("errors")
    return counts


def import_job():
    sys.path.insert(0, str(JOB.parent.resolve()))
    spec = importlib.util.spec_from_file_location("capstone_under_probe", str(JOB.resolve()))
    mod = importlib.util.module_from_spec(spec)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        spec.loader.exec_module(mod)
    return mod, buf.getvalue()


def main(argv):
    if argv not in ([], ["--empty"], ["--mutation"]):
        print(USAGE, file=sys.stderr)
        return 2
    mode = "empty" if argv == ["--empty"] else "mutation" if argv == ["--mutation"] else "normal"
    ck = Checks()
    # S3: G0 on every input file of Section 34.3 (all modes) and the holdout files
    total = matched = 0
    for p, (n, h) in sorted(FILES.items()):
        pp = pathlib.Path(p)
        if not pp.is_file():
            ck.fail("G0", "G0 FAIL: %s missing" % p)
            continue
        total += 1
        lines, digest = data_lines(p), sha_file(p)
        if lines != n:
            ck.fail("G0", "G0 FAIL: %s lines %d expected %d" % (p, lines, n))
        elif digest != h:
            ck.fail("G0", "G0 FAIL: %s sha256 %s..." % (p, digest[:8]))
        else:
            matched += 1
    print("INPUTS %d files; %d lines; %d match" % (len(FILES), sum(n for n, _ in FILES.values()), matched))
    if ck.close("G0") == "FAIL":
        print("VERIFY FAILED: G0")
        return 1
    OUT = pathlib.Path("output/ch34") / mode
    if not str(OUT.resolve()).endswith("output/ch34/" + mode):
        print("REFUSED: OUT must end with output/ch34/%s" % mode)
        return 1
    shutil.rmtree(OUT, ignore_errors=True)
    # S4: V0
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("ch34-verify").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    py = "%d.%d.%d" % sys.version_info[:3]
    pys = md.version("pyspark")
    java = str(spark._jvm.System.getProperty("java.version"))
    print("PYTHON %s" % py)
    print("PYSPARK %s" % pys)
    print("JAVA %s" % java)
    if not py.startswith(PYTHON_SERIES + "."):
        ck.fail("V0", "V0 Python %s, expected %s.x" % (py, PYTHON_SERIES))
    if pys != "4.1.1":
        ck.fail("V0", "V0 PySpark %s, expected 4.1.1" % pys)
    if not (java == "21" or java.startswith("21.")):
        ck.fail("V0", "V0 Java %s, expected 21" % java)
    if ck.close("V0") == "FAIL":
        print("VERIFY FAILED: V0")
        spark.stop()
        return 1
    # S5
    before_out = snapshot("output", pathlib.Path(OUT))
    runs = []
    inputs = MODE_INPUTS[mode]
    # S6: the runs
    practice = run_job(inputs, "2026-03-30", OUT / "practice", "practice", runs=runs)
    rerun = holdout = None
    p_snap = None
    if mode != "mutation":
        p_snap = tree(OUT / "practice")
        rerun = run_job(inputs, "2026-03-30", OUT / "practice", "rerun", runs=runs)
        p_after = tree(OUT / "practice")
        holdout = run_job(HOLDOUT, "2026-04-06", OUT / "holdout", "holdout", runs=runs)
        defects = {}
        for d in ("d1", "d2", "d3"):
            defects[d] = {"job": run_job(inputs, "2026-03-30", OUT / "defects" / d, d, defect=d, runs=runs)}
            defects[d]["tests"] = run([sys.executable, str(DEFECTS), d, "-m", "pytest", "-q", "-p", "no:cacheprovider", str(TESTS)],
                                      "tests-" + d, runs)
        clean = run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", str(TESTS)], "tests", runs)
    # S7: read-backs
    rb = readback(spark, OUT / "practice") if mode != "mutation" else None
    # S9: checks
    exp = EXPECT.get(mode)
    # R1
    if mode == "mutation":
        if practice["exit"] != 1:
            ck.fail("R1", "R1 exit=%d" % practice["exit"])
        elif practice["lines"] != [MUTATION_LINE] or not practice["out"].endswith("\n"):
            ck.fail("R1", "R1 line %d" % (1 if not practice["lines"] or practice["lines"][0] != MUTATION_LINE else 2))
    else:
        if practice["exit"] != 0:
            ck.fail("R1", "R1 exit=%d" % practice["exit"])
        else:
            L = practice["lines"]
            if len(L) != 3:
                ck.fail("R1", "R1 line %d" % (min(len(L), 3) + (1 if len(L) < 3 else 0)))
            elif L[0] != exp["lines"][0]:
                ck.fail("R1", "R1 line 1")
            elif L[1] != exp["lines"][1]:
                ck.fail("R1", "R1 line 2")
            elif not THREE.match(L[2]):
                ck.fail("R1", "R1 line 3")
    ck.close("R1")
    if mode != "mutation":
        # B1, B2, B3
        for chk, key, rows_key, text_key, label in (("B1", "weekly_summary", "w_rows", "w_text", "B1"),
                                                    ("B2", "clinic_week", "c_rows", "c_text", "B2"),
                                                    ("B3", "quarantine", "q_rows", "q_text", "B3")):
            if rb is None:
                ck.fail(chk, "%s no published pack" % chk)
            elif chk == "B2" and rb["c_types"].get("dna_rate_pct") != "decimal(4,1)":
                ck.fail(chk, "B2 dna_rate_pct is %s" % rb["c_types"].get("dna_rate_pct"))
            else:
                digest = sha_bytes(rb[text_key].encode("utf-8"))
                if digest != exp[key]:
                    ck.fail(chk, "%s %d rows sha256=%s..." % (chk, rb[rows_key], digest[:8]))
            ck.close(chk, note=" (%d rows)" % rb[rows_key] if rb else "")
        # M1
        entries = sorted(os.listdir(OUT / "practice")) if (OUT / "practice").is_dir() else []
        folders = [e for e in entries if (OUT / "practice" / e).is_dir()]
        cur = (OUT / "practice" / "CURRENT")
        if entries != sorted(["CURRENT"] + folders) or len(folders) != 1 or not cur.is_file():
            ck.fail("M1", "M1 OUT/practice holds %s, expected CURRENT and one folder" % entries)
        else:
            text = cur.read_bytes().decode("ascii", "replace")
            if not re.match(r"^pack-[0-9a-f]{12}\n$", text) or text.strip() != folders[0]:
                ck.fail("M1", "M1 CURRENT is %r, folder %s" % (text, folders[0]))
            else:
                mb = (OUT / "practice" / folders[0] / "run-manifest.json").read_bytes() if (
                    OUT / "practice" / folders[0] / "run-manifest.json").is_file() else b""
                if len(mb) != exp["bytes"] or sha_bytes(mb) != exp["manifest"]:
                    ck.fail("M1", "M1 manifest %d bytes sha256=%s..." % (len(mb), sha_bytes(mb)[:8]))
                m3 = THREE.match(practice["lines"][2]) if len(practice["lines"]) == 3 else None
                if not m3 or "pack-" + m3.group(2)[:12] != folders[0] or m3.group(1) != folders[0][5:] or m3.group(2) != sha_bytes(mb):
                    ck.fail("M1", "M1 R1 line 3 does not name the pack and the manifest SHA-256")
        ck.close("M1")
        # P1
        if rerun["exit"] != 0:
            ck.fail("P1", "P1 second run exit=%d" % rerun["exit"])
        else:
            # R1B (W2-M-134): spec P1 "UNCHANGED <pack> sha256=<the same>": the pack and digest the first run published
            # (M1 alone judges the digest against the expected manifest).
            m_first = THREE.match(practice["lines"][2]) if len(practice["lines"]) == 3 else None
            want = ("UNCHANGED pack-%s sha256=%s" % (m_first.group(1), m_first.group(2))) if m_first else None
            if rerun["lines"][:2] != practice["lines"][:2]:
                ck.fail("P1", "P1 lines 1 and 2 differ from the first run")
            elif len(rerun["lines"]) != 3 or rerun["lines"][2] != want:
                ck.fail("P1", "P1 line 3 is %r" % (rerun["lines"][2] if len(rerun["lines"]) > 2 else None))
            if p_after != p_snap:
                for k in sorted(set(p_snap) | set(p_after)):
                    if k not in p_after:
                        ck.fail("P1", "P1 removed %s" % k)
                    elif k not in p_snap:
                        ck.fail("P1", "P1 added %s" % k)
                    elif p_snap[k] != p_after[k]:
                        ck.fail("P1", "P1 changed %s" % k)
        ck.close("P1")
        # Z1 (S8)
        facilities = spark.read.option("header", True).csv(FAC)
        try:
            mod, printed = import_job()
            probe = spark.createDataFrame([(z, f, s) for z, f, s, _ in ZPROBE], "appointment_id string, facility_code string, s string")
            probe = probe.withColumn("scheduled_start_utc", F.to_timestamp("s", "yyyy-MM-dd'T'HH:mm:ss'Z'")).drop("s")
            got = {r["appointment_id"]: r["local_date"].isoformat() for r in mod.local_dates(probe, facilities).collect()}
            if printed:
                ck.fail("Z1", "Z1 the job printed on import")
            if len(got) != 6:
                ck.fail("Z1", "Z1 %d rows, expected 6" % len(got))
            else:
                for z, f, s, want in ZPROBE:
                    if got.get(z) != want:
                        ck.fail("Z1", "Z1 %s %s expected %s" % (z, got.get(z), want))
                        break
        except Exception as e:  # noqa: BLE001
            ck.fail("Z1", "Z1 %s: %s" % (type(e).__name__, str(e).splitlines()[0][:120] if str(e) else ""))
        ck.close("Z1", note=" (6 rows)")
        # H1
        h = None
        if holdout["exit"] != 0:
            ck.fail("H1", "H1 exit")
        else:
            L = holdout["lines"]
            held3 = "PUBLISHED pack-%s sha256=%s" % (HOLD_MANIFEST[:12], HOLD_MANIFEST)
            if len(L) < 1 or L[0] != HOLD_LINES[0]:
                ck.fail("H1", "H1 line 1")
            elif len(L) < 2 or L[1] != HOLD_LINES[1]:
                ck.fail("H1", "H1 line 2")
            elif len(L) != 3 or L[2] != held3:
                ck.fail("H1", "H1 line 3")
            else:
                hp = pack_of(OUT / "holdout")
                if hp is None or sha_bytes((hp / "run-manifest.json").read_bytes()) != HOLD_MANIFEST:
                    ck.fail("H1", "H1 manifest")
        ck.close("H1")
        # X1
        if mode == "empty":
            ck.close("X1", inconclusive="no defect can change an empty week's output")
        else:
            practice_sha = sha_bytes(rb["manifest"]) if rb else None
            for d in ("d1", "d2", "d3"):
                dj, dt_ = defects[d]["job"], defects[d]["tests"]
                dp = pack_of(OUT / "defects" / d)
                if dj["exit"] != 0 or dp is None:
                    ck.fail("X1", "X1 %s exit=%d" % (d, dj["exit"]))
                elif sha_bytes((dp / "run-manifest.json").read_bytes()) == practice_sha:
                    ck.fail("X1", "X1 %s changes nothing" % d)
                if dt_["exit"] == 0:
                    ck.fail("X1", "X1 %s no test failed" % d)
            ck.close("X1", note=" (3 defects)")
        # T1
        cnt = pytest_counts(clean["out"])
        n = cnt["passed"] + cnt["failed"] + cnt["skipped"] + cnt["error"]
        if clean["exit"] != 0:
            ck.fail("T1", "T1 pytest exit=%d (%d failed)" % (clean["exit"], cnt["failed"] + cnt["error"]))
        elif n < 8:
            ck.fail("T1", "T1 %d tests collected, expected at least 8" % n)
        elif cnt["skipped"]:
            ck.fail("T1", "T1 %d skipped" % cnt["skipped"])
        ck.close("T1", note=" (%d tests)" % n)
        # C1, D1 (normal only)
        if mode == "normal":
            claims = None
            try:
                claims = json.loads(CLAIMS.read_text(encoding="utf-8"))
            except Exception as e:  # noqa: BLE001
                ck.fail("C1", "C1 claims.json unreadable: %s" % type(e).__name__)
            if claims is not None:
                if not isinstance(claims, dict) or sorted(claims) != sorted(CLAIM_KEYS):
                    ck.fail("C1", "C1 keys %s expected %s" % (sorted(claims) if isinstance(claims, dict) else claims, sorted(CLAIM_KEYS)))
                elif rb is not None:
                    cw = {r["facility_code"]: r for r in rb["c_rows_list"]}
                    man = json.loads(rb["manifest"].decode("ascii"))
                    tot = lambda k: sum(r[k] for r in cw.values())  # noqa: E731
                    truth = {"appointments": man["counts"]["appointments"], "attended": tot("attended"),
                             "cancelled": tot("cancelled"), "did_not_attend": tot("did_not_attend"),
                             "dna_rate_pct": {k: (None if r["dna_rate_pct"] is None else str(r["dna_rate_pct"])) for k, r in sorted(cw.items())},
                             "duplicates": man["counts"]["duplicates"], "outcome_not_recorded": tot("booked"),
                             "outside_week": man["counts"]["outside_week"], "pack": rb["pack"], "quarantined": rb["q_rows"],
                             "rescheduled": tot("rescheduled"), "superseded": man["counts"]["superseded"]}
                    for k in CLAIM_KEYS:
                        if claims[k] != truth[k] or type(claims[k]) is bool:
                            ck.fail("C1", "C1 %s %s expected %s" % (k, json.dumps(claims[k]), json.dumps(truth[k])))
                            break
            ck.close("C1")
            try:
                text = DEFENCE.read_text(encoding="utf-8")
            except OSError:
                text = None
                ck.fail("D1", "D1 DEFENCE.md missing")
            if text is not None:
                h2 = [ln.rstrip() for ln in text.splitlines() if ln.startswith("## ")]
                low = text.lower()
                if h2 != HEADINGS:
                    ck.fail("D1", "D1 headings %s" % h2)
                elif rb is None or rb["pack"] not in text:
                    ck.fail("D1", "D1 pack name missing")
                else:
                    miss = [w for w in MUST_HAVE if w.lower() not in low]
                    bad = [w for w in BANNED if re.search(r"\b%s\b" % w, low)]
                    if miss:
                        ck.fail("D1", "D1 missing word %s" % miss[0])
                    elif bad:
                        ck.fail("D1", "D1 banned word %s" % bad[0])
            ck.close("D1")
    else:
        if (OUT / "practice").exists() and any((OUT / "practice").iterdir()):
            ck.fail("M1", "M1 OUT/practice is not empty after a failed run")
        ck.close("M1")
    # I1
    after_out = snapshot("output", pathlib.Path(OUT))
    for k in sorted(set(before_out) | set(after_out)):
        if k not in after_out:
            ck.fail("I1", "I1 removed %s" % k)
        elif k not in before_out:
            ck.fail("I1", "I1 added %s" % k)
        elif before_out[k] != after_out[k]:
            ck.fail("I1", "I1 changed %s" % k)
    ck.close("I1")
    # U1 (recorded only)
    print("RECORDED spark %s" % spark.version)
    if rb:
        print("RECORDED parquet files in the practice pack: %s" % rb["files"])
    for r in runs:
        print("RECORDED %s stderr_bytes=%d duration_s=%.1f" % (r["label"], len(r["err"].encode()), r["dur"]))
    spark.stop()
    order = ["G0", "V0", "R1", "B1", "B2", "B3", "M1", "P1", "Z1", "H1", "X1", "T1", "C1", "D1", "I1"]
    if mode == "mutation":
        failed = [c for c in order if ck.result.get(c) == "FAIL"]
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            return 1
        print("MUTATION OK")
        return 0
    failed = [c for c in order if ck.result.get(c) == "FAIL"]
    inconc = [c for c in order if ck.result.get(c) == "INCONCLUSIVE"]
    r = ck.result
    if all(r.get(c) == "PASS" for c in ("R1", "B1", "B2", "B3", "M1", "P1")):
        print("PIPELINE OK")
    if all(r.get(c) == "PASS" for c in ("Z1", "H1")):
        print("GENERAL OK")
    if all(r.get(c) == "PASS" for c in ("X1", "T1")):
        print("TESTED OK")
    if all(r.get(c) == "PASS" for c in ("C1", "D1")):
        print("DEFENDED OK")
    if failed:
        print("VERIFY FAILED: %s" % ", ".join(failed))
        return 1
    if inconc:
        print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconc))
        return 3
    print("VERIFY OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
