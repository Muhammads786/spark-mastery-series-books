"""Chapter 31 verification application (Section 31.4.2): checks the installed healix-pipeline wheel and its runs.

It builds and installs nothing. Order: G0, V0, P1, C1, C2 (no Spark), then the launches, S1, B1, R1, M1, U1.
    python labs/ch31/verify_packaging.py [--empty | --mutation]
Exit 0 OK (mutation: the planted conflict stopped the job), 1 failed, 2 bad arguments, 3 inconclusive.

Colab baseline (D-144): Python 3.13.x is the supported interpreter of the Colab evidence, so V0 checks the 3.13 series
(the chapter master's wording says 3.12; reported, not edited). The console command is located from the installed
distribution's RECORD (the scripts folder pip used), falling back to the interpreter's folder; the chapter's constant
Path(sys.executable).parent / "healix-hourly" assumes a .venv (Plan v3 T-08: derive the path, do not assume a .venv).
"""
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time
import tomllib
import traceback
import zipfile
from collections import Counter

PYTHON_SERIES = "3.13"
PROJECT = pathlib.Path("labs/ch31/healix-pipeline")
CONF = PROJECT / "conf"
WHEEL = pathlib.Path("wheelhouse/ch31/healix_pipeline-0.31.0-py3-none-any.whl")
USAGE = "usage: python labs/ch31/verify_packaging.py [--empty | --mutation]"
SCHEMA = "struct<hour_start_utc:timestamp,hour_local:string,facility_code:string,status:string,events:bigint>"
# P1(4): the files under the imported healix_pipeline/ folder, without __pycache__ (an editable install lists the
# source tree's, as the chapter's 3a and ex02 n1 expect).
TEN = sorted("healix_pipeline/" + n for n in (
    "__init__.py", "__main__.py", "cli.py", "config.py", "contract.py", "defaults.toml", "manifest.py",
    "transforms.py", "jobs/__init__.py", "jobs/hourly.py"))

FILES = {
    "data/healix/ch29/events-01.json": (60, "285aab84df0b32150afb9e24cae4fc3876d72907f80502430b96bed662168cd6"),
    "data/healix/ch29/events-02.json": (64, "d3175db267df90922e556e363c5db19181d934da715daa164fa3843a71883dbc"),
    "data/healix/ch29/events-03.json": (68, "b5ce6833328452bbbd4f67804a731cc0283adbb206f621c198ff799b77e8aa4c"),
    "data/healix/ch29/events-04.json": (70, "80b0a8a1a241cb5896f72d775279a0c427308f25d8835328764b8408e18af125"),
    "data/healix/ch29/events-05.json": (70, "b5fe3de7c8750d00e83576fb157d8667cb27cf32f2d4839c485c1076df86ea08"),
    "data/healix/ch29/events-06.json": (68, "388eec1d4b2a2cc09d3be5e11011072807576bb0293023ab3b2c7f480ff29955"),
    "data/healix/ch30/events-07.json": (70, "90b50e0e5b064f348783eb82baaed212898a2cb215a095e953b90f97dd610084"),
    "data/healix/ch30/events-08.json": (30, "11931fbf37512cc2f70605ecef52c1cb05f77f94b4e66693666cda45032b0abf"),
    "data/healix/ch30/events-08-mutation.json": (30, "04c647df25c61b8d7be4085b7eec1edcbe5dd120a90b4acc6059d2f0ca94a62e"),
    "data/healix/ch29/events-empty.json": (0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
}
SIX = ["data/healix/ch29/events-%02d.json" % n for n in range(1, 7)]
PROFILE_FILES = {
    "dev": SIX,
    "test": SIX + ["data/healix/ch30/events-07.json", "data/healix/ch30/events-08.json"],
    "empty": ["data/healix/ch29/events-empty.json"],
    "mutation": SIX + ["data/healix/ch30/events-07.json", "data/healix/ch30/events-08-mutation.json"],
}
MODE_PROFILES = {"normal": ("dev", "test"), "empty": ("empty",), "mutation": ("mutation",)}
ALL3 = ["HX-BLK", "HX-CBD", "HX-PAR"]
# Scenarios a-e (Section 31.3): arguments, environment, expected configuration (output_dir added per mode).
SCENARIOS = {
    "a": (["--conf-dir", str(CONF), "--profile", "dev"], {}, "dev", ALL3, 4),
    "b": (["--conf-dir", str(CONF), "--profile", "test"], {}, "test", ALL3, 4),
    "c": (["--conf-dir", str(CONF), "--profile", "test"], {"HEALIX_CLINICS": "HX-CBD"}, "test", ["HX-CBD"], 4),
    "d": (["--conf-dir", str(CONF), "--profile", "test", "--set", "clinics=HX-PAR,HX-BLK"],
          {"HEALIX_CLINICS": "HX-CBD"}, "test", ["HX-BLK", "HX-PAR"], 4),
    "e": ([], {"HEALIX_PROFILE": "test", "HEALIX_CONF_DIR": str(CONF), "HEALIX_SHUFFLE_PARTITIONS": "8"},
          "test", ALL3, 8),
}
EMPTY_SCENARIO = (["--conf-dir", str(CONF), "--profile", "empty"], {}, "empty", ALL3, 4)
EXPECTED_ROWS = {"a": (74, 380), "b": (96, 472), "c": (31, 158), "d": (65, 314), "e": (96, 472), "empty": (0, 0)}
MANIFEST_SHA = {
    "a": "d8570a7f1cf301b0206553b3dae377ee759d8d09ae25a9f3353772d83983c3a5",
    "b": "691abd8d78b8c3ee14020f3ff8612c6c5cd64a56cf342a668522322034a6ea6a",
    "c": "2091b6e8a50e83fb5d043730d83f7a8fb5ac1daa92a8d4299c81ef9a3a31ff8c",
    "d": "151fcb6ebc385e53b4941ea6115c311d118f14f9c40c744213b8a82d4c9a4bed",
    "e": "aa9bb69729730b0bcbd13615076ae1af6eb78e0e0da343d5a9aa1f55ab50a159",
    "empty": "68e2e1000bf99e595a8955d91c223ed31313400eb7f9ab2bffb472e402b9b60c",
}
# Bad configurations k1-k9 (Section 31.3): arguments after the command, environment, the one stderr line.
BADCONF = "badconf"
BAD = {
    "k1": (None, {}, "CONFIG ERROR: unknown key 'shufle_partitions' in typo.toml"),
    "k2": (["--set", "shuffle_partitions=four"], {}, "CONFIG ERROR: shuffle_partitions: expected a positive integer, got 'four'"),
    "k3": ([], {"HEALIX_CLINICS": "HX-BNE"}, "CONFIG ERROR: clinics: unknown clinic 'HX-BNE'"),
    "k4": (["--set", "output_dir=/tmp/healix"], {}, "CONFIG ERROR: output_dir must be under output/ch31/"),
    "k5": ("prod", {}, "CONFIG ERROR: no profile 'prod'"),
    "k6": (["--set", "session_time_zone=Australia/Sydney"], {}, "CONFIG ERROR: session_time_zone must be UTC"),
    "k7": (["--set", "shuffle_partitions=0"], {}, "CONFIG ERROR: shuffle_partitions: expected a positive integer, got '0'"),
    "k8": ("noconf", {}, "CONFIG ERROR: no conf dir (--conf-dir or HEALIX_CONF_DIR)"),
    "k9": (["--set", "shuffle=3"], {}, "CONFIG ERROR: unknown key 'shuffle' in --set"),
}
MUTATION_LINE = "CONTRACT FAILED: events-08-mutation.json:6 E30-0036 differs in [status] from events-07.json"

# a: 74 rows, total 380 (fixtures Section 4.3; hour_local without the year 2026-, clinic without HX-)
TABLE_A = """
    04-07 17:00|BLK|attended|1, 04-07 17:00|PAR|rescheduled|1, 04-07 18:00|BLK|attended|13, 04-07 18:00|BLK|cancelled|4, 04-07 18:00|BLK|did_not_attend|2,
    04-07 18:00|BLK|rescheduled|2, 04-07 18:00|CBD|attended|12, 04-07 18:00|CBD|cancelled|4, 04-07 18:00|CBD|did_not_attend|2, 04-07 18:00|CBD|rescheduled|2,
    04-07 18:00|PAR|attended|13, 04-07 18:00|PAR|cancelled|4, 04-07 18:00|PAR|did_not_attend|2, 04-07 18:00|PAR|rescheduled|2, 04-07 19:00|BLK|attended|12,
    04-07 19:00|BLK|cancelled|5, 04-07 19:00|BLK|did_not_attend|2, 04-07 19:00|BLK|rescheduled|2, 04-07 19:00|CBD|attended|13, 04-07 19:00|CBD|cancelled|4,
    04-07 19:00|CBD|did_not_attend|3, 04-07 19:00|CBD|rescheduled|2, 04-07 19:00|PAR|attended|14, 04-07 19:00|PAR|cancelled|4, 04-07 19:00|PAR|did_not_attend|2,
    04-07 19:00|PAR|rescheduled|2, 04-07 20:00|BLK|attended|13, 04-07 20:00|BLK|cancelled|4, 04-07 20:00|BLK|did_not_attend|2, 04-07 20:00|BLK|rescheduled|2,
    04-07 20:00|CBD|attended|14, 04-07 20:00|CBD|cancelled|4, 04-07 20:00|CBD|did_not_attend|2, 04-07 20:00|CBD|rescheduled|2, 04-07 20:00|PAR|attended|12,
    04-07 20:00|PAR|cancelled|5, 04-07 20:00|PAR|did_not_attend|2, 04-07 20:00|PAR|rescheduled|2, 04-07 21:00|BLK|attended|12, 04-07 21:00|BLK|cancelled|4,
    04-07 21:00|BLK|did_not_attend|2, 04-07 21:00|BLK|rescheduled|3, 04-07 21:00|CBD|attended|13, 04-07 21:00|CBD|cancelled|5, 04-07 21:00|CBD|did_not_attend|2,
    04-07 21:00|CBD|rescheduled|2, 04-07 21:00|PAR|attended|12, 04-07 21:00|PAR|cancelled|4, 04-07 21:00|PAR|did_not_attend|3, 04-07 21:00|PAR|rescheduled|2,
    04-07 22:00|BLK|attended|12, 04-07 22:00|BLK|cancelled|5, 04-07 22:00|BLK|did_not_attend|2, 04-07 22:00|BLK|rescheduled|2, 04-07 22:00|CBD|attended|13,
    04-07 22:00|CBD|cancelled|4, 04-07 22:00|CBD|did_not_attend|2, 04-07 22:00|CBD|rescheduled|2, 04-07 22:00|PAR|attended|13, 04-07 22:00|PAR|cancelled|4,
    04-07 22:00|PAR|did_not_attend|2, 04-07 22:00|PAR|rescheduled|2, 04-07 23:00|BLK|attended|12, 04-07 23:00|BLK|cancelled|4, 04-07 23:00|BLK|did_not_attend|2,
    04-07 23:00|BLK|rescheduled|2, 04-07 23:00|CBD|attended|12, 04-07 23:00|CBD|cancelled|4, 04-07 23:00|CBD|did_not_attend|2, 04-07 23:00|CBD|rescheduled|2,
    04-07 23:00|PAR|attended|12, 04-07 23:00|PAR|cancelled|4, 04-07 23:00|PAR|did_not_attend|2, 04-07 23:00|PAR|rescheduled|2,
"""
# b: 96 rows, total 472 (fixtures Section 4.3; hour_local without the year 2026-, clinic without HX-)
TABLE_B = """
    04-07 17:00|BLK|attended|1, 04-07 17:00|PAR|rescheduled|1, 04-07 18:00|BLK|attended|13, 04-07 18:00|BLK|cancelled|4, 04-07 18:00|BLK|did_not_attend|2,
    04-07 18:00|BLK|rescheduled|2, 04-07 18:00|CBD|attended|12, 04-07 18:00|CBD|cancelled|4, 04-07 18:00|CBD|did_not_attend|2, 04-07 18:00|CBD|rescheduled|2,
    04-07 18:00|PAR|attended|13, 04-07 18:00|PAR|cancelled|4, 04-07 18:00|PAR|did_not_attend|2, 04-07 18:00|PAR|rescheduled|2, 04-07 19:00|BLK|attended|12,
    04-07 19:00|BLK|cancelled|5, 04-07 19:00|BLK|did_not_attend|2, 04-07 19:00|BLK|rescheduled|2, 04-07 19:00|CBD|attended|13, 04-07 19:00|CBD|cancelled|4,
    04-07 19:00|CBD|did_not_attend|3, 04-07 19:00|CBD|rescheduled|2, 04-07 19:00|PAR|attended|14, 04-07 19:00|PAR|cancelled|4, 04-07 19:00|PAR|did_not_attend|2,
    04-07 19:00|PAR|rescheduled|2, 04-07 20:00|BLK|attended|13, 04-07 20:00|BLK|cancelled|4, 04-07 20:00|BLK|did_not_attend|2, 04-07 20:00|BLK|rescheduled|2,
    04-07 20:00|CBD|attended|15, 04-07 20:00|CBD|cancelled|4, 04-07 20:00|CBD|did_not_attend|2, 04-07 20:00|CBD|rescheduled|2, 04-07 20:00|PAR|attended|13,
    04-07 20:00|PAR|cancelled|5, 04-07 20:00|PAR|did_not_attend|2, 04-07 20:00|PAR|rescheduled|2, 04-07 21:00|BLK|attended|12, 04-07 21:00|BLK|cancelled|4,
    04-07 21:00|BLK|did_not_attend|2, 04-07 21:00|BLK|rescheduled|3, 04-07 21:00|CBD|attended|14, 04-07 21:00|CBD|cancelled|5, 04-07 21:00|CBD|did_not_attend|2,
    04-07 21:00|CBD|rescheduled|2, 04-07 21:00|PAR|attended|12, 04-07 21:00|PAR|cancelled|5, 04-07 21:00|PAR|did_not_attend|3, 04-07 21:00|PAR|rescheduled|2,
    04-07 22:00|BLK|attended|12, 04-07 22:00|BLK|cancelled|5, 04-07 22:00|BLK|did_not_attend|2, 04-07 22:00|BLK|rescheduled|2, 04-07 22:00|CBD|attended|13,
    04-07 22:00|CBD|cancelled|4, 04-07 22:00|CBD|did_not_attend|2, 04-07 22:00|CBD|rescheduled|2, 04-07 22:00|PAR|attended|13, 04-07 22:00|PAR|cancelled|4,
    04-07 22:00|PAR|did_not_attend|2, 04-07 22:00|PAR|rescheduled|2, 04-07 23:00|BLK|attended|13, 04-07 23:00|BLK|cancelled|5, 04-07 23:00|BLK|did_not_attend|2,
    04-07 23:00|BLK|rescheduled|2, 04-07 23:00|CBD|attended|12, 04-07 23:00|CBD|cancelled|4, 04-07 23:00|CBD|did_not_attend|3, 04-07 23:00|CBD|rescheduled|2,
    04-07 23:00|PAR|attended|12, 04-07 23:00|PAR|cancelled|4, 04-07 23:00|PAR|did_not_attend|2, 04-07 23:00|PAR|rescheduled|3, 04-08 00:00|BLK|attended|14,
    04-08 00:00|BLK|cancelled|4, 04-08 00:00|BLK|did_not_attend|2, 04-08 00:00|BLK|rescheduled|2, 04-08 00:00|CBD|attended|13, 04-08 00:00|CBD|cancelled|4,
    04-08 00:00|CBD|did_not_attend|2, 04-08 00:00|CBD|rescheduled|2, 04-08 00:00|PAR|attended|13, 04-08 00:00|PAR|cancelled|4, 04-08 00:00|PAR|did_not_attend|2,
    04-08 00:00|PAR|rescheduled|2, 04-08 01:00|BLK|attended|3, 04-08 01:00|BLK|cancelled|1, 04-08 01:00|BLK|did_not_attend|1, 04-08 01:00|BLK|rescheduled|1,
    04-08 01:00|CBD|attended|4, 04-08 01:00|CBD|cancelled|2, 04-08 01:00|CBD|rescheduled|1, 04-08 01:00|PAR|attended|5, 04-08 01:00|PAR|cancelled|1,
    04-08 01:00|PAR|did_not_attend|1,
"""


def table_of(text):
    """The compact constant as a multiset of (hour_local, facility_code, status, events)."""
    rows = []
    for item in text.replace("\n", " ").split(","):
        item = item.strip()
        if item:
            h, f, s, e = item.split("|")
            rows.append(("2026-" + h, "HX-" + f, s, int(e)))
    return Counter(rows)


EXPECTED_TABLES = {"a": table_of(TABLE_A), "b": table_of(TABLE_B)}
EXPECTED_TABLES["c"] = Counter({k: v for k, v in EXPECTED_TABLES["b"].items() if k[1] == "HX-CBD"})
EXPECTED_TABLES["d"] = Counter({k: v for k, v in EXPECTED_TABLES["b"].items() if k[1] in ("HX-BLK", "HX-PAR")})
EXPECTED_TABLES["e"] = Counter(EXPECTED_TABLES["b"])
EXPECTED_TABLES["empty"] = Counter()


def sha256_file(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def short(sha):
    return sha[:8] + "\u2026" + sha[-4:] if sha else "-"


class Checks:
    def __init__(self):
        self.result = {}

    def fail(self, check, reason):
        print("FAIL: %s" % reason if reason.startswith(check) else "FAIL: %s %s" % (check, reason))
        self.result.setdefault(check, []).append(reason)

    def close(self, check, inconclusive=None):
        if self.result.get(check):
            print("%s FAIL" % check)
            self.result[check] = "FAIL"
        elif inconclusive:
            print("%s INCONCLUSIVE: %s" % (check, inconclusive))
            self.result[check] = "INCONCLUSIVE"
        else:
            print("%s PASS" % check)
            self.result[check] = "PASS"
        return self.result[check]


def clean_env(extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("HEALIX_")}
    env.update(extra)
    return env


def launch(label, argv, env):
    t0 = time.monotonic()
    p = subprocess.run(argv, text=True, capture_output=True, env=env)
    dur = time.monotonic() - t0
    return {"label": label, "argv": argv, "exit": p.returncode, "stdout": p.stdout, "stderr": p.stderr, "dur": dur}


def show_run(r):
    print("RUN %s: %s" % (r["label"], " ".join(str(a) for a in r["argv"])))
    for ln in r["stdout"].splitlines():
        print(ln)
    if r["exit"] != 0:
        tail = [ln for ln in r["stderr"].splitlines() if ln.strip()][-1:] or ["-"]
        print("STDERR %s last line: %s" % (r["label"], tail[0][:300]))
    print("exit=%d" % r["exit"])


def job_lines(stdout, prefixes=("CONTRACT", "HOURLY", "WROTE")):
    return [ln for ln in stdout.splitlines() if ln.startswith(prefixes)]


def g0(mode, ck):
    paths = []
    for prof in MODE_PROFILES[mode]:
        for p in PROFILE_FILES[prof]:
            if p not in paths:
                paths.append(p)
    lines = match = 0
    for p in paths:
        if not os.path.isfile(p):
            print("G0 FAIL: %s missing" % p)
            ck.result.setdefault("G0", []).append(p)
            continue
        with open(p, "rb") as fh:
            data = fh.read()
        n = len(data.decode("utf-8").splitlines())
        lines += n
        want_n, want_sha = FILES[p]
        if n != want_n:
            print("G0 FAIL: %s lines=%d expected %d" % (p, n, want_n))
            ck.result.setdefault("G0", []).append(p)
        elif hashlib.sha256(data).hexdigest() != want_sha:
            print("G0 FAIL: %s sha256 differs" % p)
            ck.result.setdefault("G0", []).append(p)
        else:
            match += 1
    print("INPUTS %d files; %d lines; %d match Chapters 29 and 30" % (len(paths), lines, match))
    return ck.close("G0")


def v0(ck):
    import importlib.metadata as md
    py = sys.version.split()[0]
    print("PYTHON %s" % py)
    if not py.startswith(PYTHON_SERIES + "."):
        ck.fail("V0", "V0 python %s expected %s.x (D-144)" % (py, PYTHON_SERIES))
    try:
        ps = md.version("pyspark")
    except md.PackageNotFoundError:
        ps = "not installed"
    print("PYSPARK %s" % ps)
    if ps != "4.1.1":
        ck.fail("V0", "V0 pyspark %s expected 4.1.1" % ps)
    with open(PROJECT / "pyproject.toml", "rb") as fh:
        want = tomllib.load(fh)["project"]["version"]
    try:
        got = md.version("healix-pipeline")
    except md.PackageNotFoundError:
        got = None
    if got is None:
        print("HEALIX-PIPELINE not installed (pyproject %s)" % want)
        ck.fail("V0", "not installed")
    else:
        print("HEALIX-PIPELINE %s (pyproject %s)" % (got, want))
        if got != want:
            ck.fail("V0", "installed %s pyproject %s" % (got, want))
    return ck.close("V0")


def console_script():
    """The healix-hourly script pip wrote, from the distribution's RECORD; else next to the interpreter."""
    import importlib.metadata as md
    try:
        for f in md.distribution("healix-pipeline").files or []:
            if f.name == "healix-hourly" and f.parent.name == "bin":
                return pathlib.Path(f.locate()).resolve()
    except md.PackageNotFoundError:
        pass
    return pathlib.Path(sys.executable).parent / "healix-hourly"


def p1(ck):
    import importlib.metadata as md
    import importlib.resources
    dist = md.distribution("healix-pipeline")
    du = json.loads(dist.read_text("direct_url.json") or "{}")
    kind = "archive" if "archive_info" in du else ("editable" if du.get("dir_info", {}).get("editable") else "other")
    wheel_sha = sha256_file(WHEEL) if WHEEL.is_file() else None
    got_hash = (du.get("archive_info") or {}).get("hash")
    hash_ok = wheel_sha is not None and got_hash == "sha256=" + wheel_sha
    print("PACKAGE installed from %s (%s, %s, %s)" % (
        du.get("url", "-").replace("file://", ""), kind,
        "editable" if "dir_info" in du else "not editable", "hash matches" if hash_ok else "hash differs"))
    print("PACKAGE direct_url.json keys %s" % sorted(du))
    if "archive_info" not in du:
        ck.fail("P1", "P1(1) no archive_info")
    if "dir_info" in du:
        ck.fail("P1", "P1(1) dir_info %s" % json.dumps(du["dir_info"], sort_keys=True))
    if not str(du.get("url", "")).endswith(str(WHEEL)):
        ck.fail("P1", "P1(1) url %s does not end in %s" % (du.get("url"), WHEEL))
    if "archive_info" in du and not hash_ok:
        ck.fail("P1", "P1(1) archive_info.hash %s, wheel now sha256=%s" % (got_hash, wheel_sha))
    loc = None
    try:
        import healix_pipeline
        loc = pathlib.Path(healix_pipeline.__file__).resolve().parent
        print("PACKAGE location %s" % loc)
        labs = pathlib.Path("labs").resolve()
        if "site-packages" not in loc.parts and "dist-packages" not in loc.parts:
            ck.fail("P1", "P1(2) __file__ %s not in site-packages" % loc)
        if loc == labs or labs in loc.parents:
            ck.fail("P1", "P1(2) __file__ %s inside labs/" % loc)
    except Exception as exc:
        ck.fail("P1", "P1(2) import failed: %s: %s" % (exc.__class__.__name__, exc))
    eps = [ep for ep in dist.entry_points if ep.group == "console_scripts" and ep.name == "healix-hourly"]
    value = eps[0].value if eps else None
    script = console_script()
    print("PACKAGE command healix-hourly = %s" % value)
    print("PACKAGE script %s (%s)" % (script, "exists" if script.exists() else "missing"))
    if value != "healix_pipeline.cli:main":
        ck.fail("P1", "P1(3) entry point %s" % value)
    if not script.exists():
        ck.fail("P1", "P1(3) %s missing" % script)
    names = []
    if loc is not None:
        names = sorted("healix_pipeline/" + p.relative_to(loc).as_posix() for p in loc.rglob("*")
                       if p.is_file() and "__pycache__" not in p.relative_to(loc).parts)
    missing = sorted(set(TEN) - set(names))
    extra = sorted(set(names) - set(TEN))
    try:
        res_ok = importlib.resources.files("healix_pipeline").joinpath("defaults.toml").is_file()
    except Exception:
        res_ok = False
    print("PACKAGE files %d (%s)" % (len(names), "defaults.toml readable" if res_ok else "defaults.toml not a file"))
    if missing or extra:
        ck.fail("P1", "P1(4) files %d missing=%s%s" % (len(names), missing, " extra=%s" % extra if extra else ""))
    if not res_ok:
        ck.fail("P1", "P1(5) defaults.toml is not a file")
    ck.close("P1")
    return script


def c1(ck, hourly, out_rel):
    for x, (args, env, prof, clinics, sp) in SCENARIOS.items():
        want = {"app_name": "healix-hourly", "clinics": clinics, "input_files": PROFILE_FILES[prof],
                "output_dir": "%s/%s" % (out_rel, x), "profile": prof, "session_time_zone": "UTC",
                "shuffle_partitions": sp}
        r = launch("C1-" + x, [str(hourly)] + args + ["--set", "output_dir=%s/%s" % (out_rel, x), "--check-config"],
                   clean_env(env))
        if r["exit"] != 0:
            print("CONFIG %s exit=%d" % (x, r["exit"]))
            ck.fail("C1", "C1 %s exit=%d" % (x, r["exit"]))
            continue
        print("CONFIG %s %s" % (x, r["stdout"].strip()))
        if r["stderr"].strip():
            ck.fail("C1", "C1 %s stderr=%s" % (x, r["stderr"].splitlines()[0]))
        try:
            got = json.loads(r["stdout"])
        except ValueError:
            ck.fail("C1", "C1 %s stdout is not JSON" % x)
            continue
        for k in sorted(want):
            if got.get(k) != want[k]:
                ck.fail("C1", "C1 %s %s=%s expected %s" % (x, k, json.dumps(got.get(k)), json.dumps(want[k])))
    ck.close("C1")


def c2(ck, hourly, out):
    bad_dir = out / BADCONF
    bad_dir.mkdir(parents=True, exist_ok=True)
    (bad_dir / "typo.toml").write_text((CONF / "test.toml").read_text(encoding="utf-8") + "shufle_partitions = 8\n",
                                       encoding="utf-8")
    for k, (spec, env, line) in BAD.items():
        if spec is None:
            args = ["--conf-dir", str(bad_dir), "--profile", "typo"]
        elif spec == "prod":
            args = ["--conf-dir", str(CONF), "--profile", "prod"]
        elif spec == "noconf":
            args = ["--profile", "test"]
        else:
            args = ["--conf-dir", str(CONF), "--profile", "test"] + spec
        r = launch(k, [str(hourly)] + args + ["--check-config"], clean_env(env))
        first = (r["stderr"].splitlines() or [""])[0]
        print("BAD %s exit=%d %s" % (k, r["exit"], first))
        if r["exit"] != 2 or r["stdout"] != "" or r["stderr"] != line + "\n":
            ck.fail("C2", "C2 %s exit=%d stderr=%s%s" % (k, r["exit"], first,
                                                           " stdout=%r" % r["stdout"][:80] if r["stdout"] else ""))
    ck.close("C2")


def session_from(cfg_fields):
    from pyspark.sql import SparkSession
    app, tz, sp = cfg_fields
    return (SparkSession.builder.master("local[2]").appName(app)
            .config("spark.sql.session.timeZone", tz)
            .config("spark.sql.shuffle.partitions", str(sp))
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate())


def by_import(label, profile, out_dir):
    """H-bi: load_config with an explicit environment, a session as cli.py makes it, jobs.hourly.run (S6)."""
    t0 = time.monotonic()
    rec = {"label": label, "argv": ["(import) load_config(%s, %r, environ={}, sets=[output_dir=%s]); "
                                    "jobs.hourly.run(spark, cfg)" % (CONF, profile, out_dir)], "stderr": ""}
    lines, spark = [], None
    try:
        from healix_pipeline.config import load_config
        from healix_pipeline.contract import check_lines, check_redeliveries
        from healix_pipeline.jobs import hourly
        cfg = load_config(str(CONF), profile, environ={}, sets=["output_dir=%s" % out_dir])
        lines.append("CONFIG profile=%s clinics=%s files=%d shuffle_partitions=%d output_dir=%s" % (
            cfg.profile, ",".join(cfg.clinics), len(cfg.input_files), cfg.shuffle_partitions, cfg.output_dir))
        n = sum(len(open(p, encoding="utf-8").read().splitlines()) for p in cfg.input_files)
        bad = sum(len(check_lines(p)) for p in cfg.input_files)
        red, conf = check_redeliveries(list(cfg.input_files))
        lines.append("CONTRACT %d files; %d lines; %d bad lines; %d redelivered; %d conflicts"
                     % (len(cfg.input_files), n, bad, red, len(conf)))
        spark = session_from((cfg.app_name, cfg.session_time_zone, cfg.shuffle_partitions))
        _, sha, rows, ev = hourly.run(spark, cfg)
        lines.append("HOURLY %d rows, total %d" % (rows, ev))
        lines.append("WROTE run-manifest.json sha256=%s" % sha)
        rec["exit"] = 0
    except Exception as exc:
        rec["exit"] = 1
        rec["stderr"] = traceback.format_exc()
        lines.append("IMPORT LAUNCH FAILED: %s: %s" % (exc.__class__.__name__, exc))
    rec["stdout"] = "\n".join(lines) + "\n"
    rec["dur"] = time.monotonic() - t0
    return rec, spark


def read_back(spark, out, x):
    tdir, mpath = out / x / "hourly_status_counts", out / x / "run-manifest.json"
    a = m = schema = None
    if tdir.is_dir():
        df = spark.read.parquet(str(tdir))
        schema = df.schema.simpleString()
        a = [tuple(r) for r in df.collect()]
    if mpath.is_file():
        m = mpath.read_bytes()
    return a, m, schema


def ms(rows):
    return Counter((r[1], r[2], r[3], r[4]) for r in rows)


def main(argv):
    if argv == []:
        mode = "normal"
    elif argv == ["--empty"]:
        mode = "empty"
    elif argv == ["--mutation"]:
        mode = "mutation"
    else:
        print(USAGE, file=sys.stderr)
        return 2
    ck = Checks()
    out_rel = "output/ch31/%s" % mode
    if g0(mode, ck) != "PASS":
        print("VERIFY FAILED: G0")
        return 1
    out = pathlib.Path(out_rel).resolve()
    if not str(out).endswith(out_rel):
        print("REFUSED: output folder %s" % out)
        return 1
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    if mode == "mutation":
        shutil.rmtree(pathlib.Path("output/ch31/mutation"), ignore_errors=True)
    if v0(ck) != "PASS":
        print("VERIFY FAILED: V0")
        return 1
    hourly = p1(ck)
    runs = {}
    if mode == "mutation":
        r = launch("H-mutation", [str(hourly), "--conf-dir", str(CONF), "--profile", "mutation"], clean_env({}))
        show_run(r)
        outs = [ln for ln in r["stdout"].splitlines() if ln.strip()]
        if r["exit"] != 1:
            ck.fail("mutation", "mutation exit=%d expected 1" % r["exit"])
        if not outs or outs[-1] != MUTATION_LINE:
            ck.fail("mutation", "mutation stdout")
        if pathlib.Path("output/ch31/mutation").exists():
            ck.fail("mutation", "mutation output/ch31/mutation exists")
        ck.close("mutation")
        print("RECORDED H-mutation duration_s=%.1f" % r["dur"])
        failed = [c for c in ("P1", "mutation") if ck.result.get(c) == "FAIL"]
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            return 1
        print("MUTATION OK")
        return 0
    c1(ck, hourly, out_rel)
    c2(ck, hourly, out)
    if mode == "normal":
        for x, (args, env, _p, _c, _s) in SCENARIOS.items():
            runs[x] = launch("H-" + x, [str(hourly)] + args + ["--set", "output_dir=%s/%s" % (out_rel, x)], clean_env(env))
            show_run(runs[x])
        b_args, b_env = SCENARIOS["b"][0], SCENARIOS["b"][1]
        runs["b-m"] = launch("H-bm", [sys.executable, "-m", "healix_pipeline"] + b_args
                             + ["--set", "output_dir=%s/b-m" % out_rel], clean_env(b_env))
        show_run(runs["b-m"])
        r1_names, imp, prof = ("b", "b-m", "b-in"), "b-in", "test"
    else:
        args, env = EMPTY_SCENARIO[0], EMPTY_SCENARIO[1]
        runs["empty"] = launch("H-empty", [str(hourly)] + args + ["--set", "output_dir=%s/empty" % out_rel], clean_env(env))
        show_run(runs["empty"])
        runs["empty-m"] = launch("H-empty-m", [sys.executable, "-m", "healix_pipeline"] + args
                                 + ["--set", "output_dir=%s/empty-m" % out_rel], clean_env(env))
        show_run(runs["empty-m"])
        r1_names, imp, prof = ("empty", "empty-m", "empty-in"), "empty-in", "empty"
    rec, spark = by_import("H-" + imp.replace("b-in", "bi"), prof, "%s/%s" % (out_rel, imp))
    runs[imp] = rec
    show_run(rec)
    if spark is None:
        spark = session_from(("healix-hourly-verify", "UTC", 4))
    try:
        backs = {x: read_back(spark, out, x) for x in runs if runs[x]["exit"] == 0}
        # S1
        judged = 0
        for x, (a, m, schema) in backs.items():
            if schema is not None:
                judged += 1
                if schema != SCHEMA:
                    ck.fail("S1", "S1 %s schema %s" % (x, schema))
        ck.close("S1", inconclusive=None if judged else "no table written")
        # B1
        names = list(SCENARIOS) if mode == "normal" else ["empty"]
        for x in names:
            r = runs[x]
            want_rows, want_ev = EXPECTED_ROWS[x]
            if r["exit"] != 0:
                ck.fail("B1", "B1 %s exit=%d" % (x, r["exit"]))
                continue
            line = "HOURLY %d rows, total %d" % (want_rows, want_ev)
            if line not in r["stdout"].splitlines():
                ck.fail("B1", "B1 %s HOURLY line %s" % (x, job_lines(r["stdout"], ("HOURLY",))))
            a = backs.get(x, (None,))[0]
            if a is None:
                ck.fail("B1", "B1 %s no table" % x)
                continue
            got, want = ms(a), EXPECTED_TABLES[x]
            if got != want:
                missing, extra = sorted((want - got).elements()), sorted((got - want).elements())
                ck.fail("B1", "B1 %s missing=%s extra=%s" % (x, missing[:4] + (["..."] if len(missing) > 4 else []),
                                                             extra[:4] + (["..."] if len(extra) > 4 else [])))
            else:
                print("B1 %s %d rows, total %d" % (x, len(a), sum(r[4] for r in a)))
        ck.close("B1")
        # R1
        if mode == "empty":
            ck.close("R1", inconclusive="empty mode: three empty tables agree whatever code ran")
        else:
            ok = True
            for x in r1_names:
                if runs[x]["exit"] != 0 or backs.get(x, (None, None))[1] is None:
                    ck.fail("R1", "R1 %s exit=%d" % (x, runs[x]["exit"]))
                    ok = False
            if ok:
                base_a, base_m = backs["b"][0], backs["b"][1]
                base_l = job_lines(runs["b"]["stdout"])
                for x in r1_names[1:]:
                    if Counter(backs[x][0]) != Counter(base_a):
                        ck.fail("R1", "R1 %s differs: table" % x)
                    if backs[x][1] != base_m:
                        ck.fail("R1", "R1 %s differs: manifest" % x)
                    if job_lines(runs[x]["stdout"]) != base_l:
                        ck.fail("R1", "R1 %s differs: job lines %s" % (x, job_lines(runs[x]["stdout"])))
                if not ck.result.get("R1"):
                    print("R1 b, b-m, b-in: same table, same manifest %s" % short(hashlib.sha256(base_m).hexdigest()))
            ck.close("R1")
        # M1
        for x in names:
            a, m = backs.get(x, (None, None, None))[:2]
            if m is None:
                ck.fail("M1", "M1 %s no manifest" % x)
                continue
            sha = hashlib.sha256(m).hexdigest()
            if sha != MANIFEST_SHA[x]:
                ck.fail("M1", "M1 %s sha=%s expected %s" % (x, sha, MANIFEST_SHA[x]))
            if "WROTE run-manifest.json sha256=%s" % sha not in runs[x]["stdout"].splitlines():
                ck.fail("M1", "M1 %s WROTE line does not print %s" % (x, short(sha)))
            try:
                res = json.loads(m.decode("ascii"))["result"]
                if a is not None and (res["rows"] != len(a) or res["events"] != sum(r[4] for r in a)):
                    ck.fail("M1", "M1 %s result %s, table %d/%d" % (x, res, len(a), sum(r[4] for r in a)))
            except (ValueError, KeyError, UnicodeDecodeError) as exc:
                ck.fail("M1", "M1 %s not a manifest: %s" % (x, exc))
            print("M1 %s %d bytes sha256=%s" % (x, len(m), short(sha)))
        if mode == "normal":
            bb, ee = backs.get("b", (None, None)), backs.get("e", (None, None))
            if bb[0] is not None and ee[0] is not None and bb[1] is not None and ee[1] is not None:
                if ms(bb[0]) != ms(ee[0]) or bb[1] == ee[1]:
                    ck.fail("M1", "M1 b/e tables equal=%s manifests differ=%s" % (ms(bb[0]) == ms(ee[0]), bb[1] != ee[1]))
            else:
                ck.fail("M1", "M1 b/e not both written")
        ck.close("M1")
        # U1 (recorded only)
        import importlib.metadata as md
        for name in ("pip", "setuptools"):
            try:
                print("RECORDED %s %s" % (name, md.version(name)))
            except md.PackageNotFoundError:
                print("RECORDED %s not installed" % name)
        if WHEEL.is_file():
            with zipfile.ZipFile(WHEEL) as z:
                wnames = z.namelist()
            print("RECORDED wheel %d bytes sha256=%s" % (WHEEL.stat().st_size, sha256_file(WHEEL)))
            print("RECORDED wheel dist-info names %s" % sorted(n.split("/", 1)[1] for n in wnames if ".dist-info/" in n))
        try:
            dist = md.distribution("healix-pipeline")
            print("RECORDED installed dist-info names %s" % sorted(
                str(f).split("/", 1)[1] for f in (dist.files or []) if ".dist-info/" in str(f) and "__pycache__" not in str(f)))
        except md.PackageNotFoundError:
            pass
        for x, r in runs.items():
            print("RECORDED %s duration_s=%.1f" % (r["label"], r["dur"]))
    finally:
        spark.stop()
    order = ["G0", "V0", "P1", "C1", "C2", "S1", "B1", "R1", "M1"]
    failed = [c for c in order if ck.result.get(c) == "FAIL"]
    inconc = [c for c in order if ck.result.get(c) == "INCONCLUSIVE"]
    if all(ck.result.get(c) == "PASS" for c in ("V0", "P1", "C1", "C2", "R1")):
        print("PACKAGE OK")
    if all(ck.result.get(c) == "PASS" for c in ("G0", "S1", "B1", "M1")):
        print("BUSINESS OK")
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
