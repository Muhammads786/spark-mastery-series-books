"""Chapter 32 verification application (Section 32.4.2): the direct check, then the suite run by pytest.

It starts no Spark session itself and imports nothing from healix_pipeline or pyspark. Order: G0, V0, D1, T1, T2,
T3, X1, I1, U1. python labs/ch32/verify_tests.py [--empty | --mutation]
Exit 0 OK (mutation: the planted conflict stopped the job), 1 failed, 2 bad arguments, 3 inconclusive.

Colab baseline (D-144, Plan v3 T-08): V0 checks the Python 3.13 series (the master's wording says 3.12; reported,
not edited); the console command is located from the installed distribution's RECORD; the header line T1 expects is
derived from where the installed distribution's healix_pipeline/ is (site-packages on a .venv, dist-packages on a
Debian-style interpreter), not assumed.
"""
import hashlib
import importlib.metadata as md
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

PYTHON_SERIES = "3.13"
CONF = pathlib.Path("labs/ch31/healix-pipeline/conf")
SUITE = pathlib.Path("labs/ch32")
WHEEL = pathlib.Path("wheelhouse/ch31/healix_pipeline-0.31.0-py3-none-any.whl")
USAGE = "usage: python labs/ch32/verify_tests.py [--empty | --mutation]"
HOSTILE = {"HEALIX_CLINICS": "HX-CBD", "HEALIX_SHUFFLE_PARTITIONS": "0", "HEALIX_PROFILE": "prod",
           "HEALIX_CONF_DIR": "/nonexistent"}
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
MODE_FILES = {
    "normal": SIX + ["data/healix/ch30/events-07.json", "data/healix/ch30/events-08.json"],
    "empty": ["data/healix/ch29/events-empty.json"],
    "mutation": SIX + ["data/healix/ch30/events-07.json", "data/healix/ch30/events-08-mutation.json"],
}
MODE_PROFILE = {"normal": "test", "empty": "empty", "mutation": "mutation"}
D1_LINES = {
    "normal": ["CONTRACT 8 files; 500 lines; 0 bad lines; 28 redelivered; 0 conflicts", "HOURLY 96 rows, total 472",
               "WROTE run-manifest.json sha256=691abd8d78b8c3ee14020f3ff8612c6c5cd64a56cf342a668522322034a6ea6a"],
    "empty": ["CONTRACT 1 files; 0 lines; 0 bad lines; 0 redelivered; 0 conflicts", "HOURLY 0 rows, total 0",
              "WROTE run-manifest.json sha256=68e2e1000bf99e595a8955d91c223ed31313400eb7f9ab2bffb472e402b9b60c"],
}
MUTATION_LINE = "CONTRACT FAILED: events-08-mutation.json:6 E30-0036 differs in [status] from events-07.json"
# The test register (Section 32.3): 28 IDs in collection order; S marks the six spark tests.
REGISTER = (["test_cli::test_cli_refuses_zero_partitions", "test_cli::test_cli_needs_conf_dir",
             "test_cli::test_cli_check_config"]
            + ["test_config::test_layers[%s]" % x for x in "abcde"]
            + ["test_config::test_refused[%s]" % k for k in ("k1", "k2", "k3", "k4", "k5", "k6", "k7", "k9")]
            + ["test_config::test_clinics_normalised", "test_config::test_shell_environment_ignored",
               "test_contract::test_redelivery_consistent", "test_contract::test_redelivery_conflict",
               "test_job::test_run_b", "test_job::test_run_c",
               "test_manifest::test_manifest_b", "test_manifest::test_manifest_canonical",
               "test_transforms::test_first_delivery_keeps_earliest",
               "test_transforms::test_hourly_counts_hour_boundary",
               "test_transforms::test_hourly_counts_local_date", "test_transforms::test_hourly_counts_schema"])
T = {"T%02d" % (i + 1): tid for i, tid in enumerate(REGISTER)}
SPARK = {T[t] for t in ("T21", "T22", "T25", "T26", "T27", "T28")}
DEFECTS = {
    "m1": {T["T25"]},
    "m2": {T["T21"], T["T26"], T["T27"]},
    "m3": {T["T07"]},
    "m4": {T["T07"], T["T17"]},
    "m5": {T["T01"], T["T15"]},
    "m6": {T["T21"], T["T22"], T["T23"], T["T24"]},
}


def sha256_file(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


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


def base_env(extra=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("HEALIX_")}
    env.update(extra or {})
    return env


def console_script():
    try:
        for f in md.distribution("healix-pipeline").files or []:
            if f.name == "healix-hourly" and f.parent.name == "bin":
                return pathlib.Path(f.locate()).resolve()
    except md.PackageNotFoundError:
        pass
    return pathlib.Path(sys.executable).parent / "healix-hourly"


def installed_package_dir():
    """Where the installed distribution's healix_pipeline/ folder is (an archive install: site- or dist-packages)."""
    dist = md.distribution("healix-pipeline")
    for f in dist.files or []:
        if f.parts and f.parts[0] == "healix_pipeline" and f.name == "__init__.py" and len(f.parts) == 2:
            return pathlib.Path(f.locate()).resolve().parent
    return None


def g0(mode, ck):
    lines = match = 0
    paths = MODE_FILES[mode]
    for p in paths:
        if not os.path.isfile(p):
            print("G0 FAIL: %s missing" % p)
            ck.reasons.setdefault("G0", []).append(p)
            continue
        data = pathlib.Path(p).read_bytes()
        n = len(data.decode("utf-8").splitlines())
        lines += n
        if (n, hashlib.sha256(data).hexdigest()) != FILES[p]:
            print("G0 FAIL: %s lines=%d or sha256 differs" % (p, n))
            ck.reasons.setdefault("G0", []).append(p)
        else:
            match += 1
    print("INPUTS %d files; %d lines; %d match Chapters 29 and 30" % (len(paths), lines, match))
    return ck.close("G0")


def v0(ck):
    py = sys.version.split()[0]
    print("PYTHON %s" % py)
    if not py.startswith(PYTHON_SERIES + "."):
        ck.fail("V0", "V0 python %s expected %s.x (D-144)" % (py, PYTHON_SERIES))
    for name, want in (("pyspark", "4.1.1"), ("pytest", "9.1.1")):
        try:
            got = md.version(name)
        except md.PackageNotFoundError:
            got = "not installed"
        print("%s %s" % (name.upper(), got))
        if got != want:
            ck.fail("V0", "V0 %s %s expected %s" % (name, got, want))
    try:
        got = md.version("healix-pipeline")
        du = json.loads(md.distribution("healix-pipeline").read_text("direct_url.json") or "{}")
    except md.PackageNotFoundError:
        got, du = None, {}
    kind = "wheel" if ("archive_info" in du and "dir_info" not in du
                       and str(du.get("url", "")).endswith(str(WHEEL))) else ("editable" if "dir_info" in du else "?")
    print("HEALIX-PIPELINE %s (%s)" % (got, kind))
    if got != "0.31.0":
        ck.fail("V0", "V0 healix-pipeline %s expected 0.31.0" % got)
    elif kind != "wheel":
        ck.fail("V0", "V0 healix-pipeline not installed from %s: direct_url.json keys %s" % (WHEEL, sorted(du)))
    return ck.close("V0")


def snapshot(out, d1out):
    snap = {}
    root = pathlib.Path("output")
    if not root.is_dir():
        return snap
    for p in root.rglob("*"):
        rp = p.resolve()
        if rp == out or out in rp.parents or rp == d1out or d1out in rp.parents:
            continue
        if p.is_file():
            st = p.stat()
            snap[str(p)] = (st.st_size, st.st_mtime_ns)
    return snap


def pytest_run(label, out, target, extra_args=(), env_extra=None, defect=None):
    env = base_env({"TZ": "Australia/Sydney"})
    env.update(env_extra or {})
    args = [sys.executable, "-m", "pytest", "-c", str(SUITE / "pytest.ini"), str(target)] + list(extra_args)
    if defect:
        old = env.get("PYTHONPATH")
        env["PYTHONPATH"] = str(SUITE / "defects") + (os.pathsep + old if old else "")
        args += ["-p", "healix_defects", "--defect", defect]
    xml = out / ("%s.xml" % label)
    args += ["--junitxml", str(xml), "--basetemp", str(out / "tmp" / label)]
    t0 = time.monotonic()
    p = subprocess.run(args, text=True, capture_output=True, env=env)
    rec = {"label": label, "exit": p.returncode, "stdout": p.stdout, "stderr": p.stderr, "dur": time.monotonic() - t0,
           "xml": xml, "args": args}
    rec.update(read_junit(xml))
    return rec


def read_junit(xml):
    if not xml.is_file():
        return {"tests": None, "ids": [], "failed": set(), "counts": None}
    root = ET.parse(xml).getroot()
    suite = root if root.tag == "testsuite" else root.find("testsuite")
    counts = {k: int(suite.get(k, 0)) for k in ("tests", "failures", "errors", "skipped")}
    ids, failed, err = [], set(), set()
    for tc in suite.iter("testcase"):
        cls = tc.get("classname", "")
        cls = cls[len("tests."):] if cls.startswith("tests.") else cls
        tid = "%s::%s" % (cls, tc.get("name"))
        ids.append(tid)
        if tc.find("failure") is not None:
            failed.add(tid)
        if tc.find("error") is not None:
            err.add(tid)
    return {"tests": counts["tests"], "counts": counts, "ids": ids, "failed": failed | err,
            "time": suite.get("time"), "hostname": suite.get("hostname"), "timestamp": suite.get("timestamp")}


def show(rec, with_failed=False):
    c = rec["counts"] or {"tests": "-", "failures": "-", "errors": "-", "skipped": "-"}
    line = "RUN %s exit=%d tests=%s failures=%s errors=%s skipped=%s" % (
        rec["label"], rec["exit"], c["tests"], c["failures"], c["errors"], c["skipped"])
    if with_failed:
        line += " failed=[%s]" % ", ".join(sorted(rec["failed"]))
    print(line)
    summary = [ln for ln in rec["stdout"].splitlines() if ln.startswith("=") and ("passed" in ln or "failed" in ln
                                                                                  or "error" in ln or "no tests" in ln)]
    print("PYTEST %s %s" % (rec["label"], summary[-1].strip("= ") if summary else "-"))


def header_ok(rec, pkg_dir):
    want = "healix-pipeline 0.31.0 from %s" % pkg_dir
    lines = [ln for ln in rec["stdout"].splitlines() if ln.startswith("healix-pipeline ")]
    return want in rec["stdout"].splitlines(), (lines[0] if lines else "(no header line)")


def judge_full(ck, check, rec, pkg_dir, register, header=True):
    if rec["exit"] != 0 and not rec["failed"]:
        ck.fail(check, "%s exit=%d" % (check, rec["exit"]))
    if rec["ids"] != register:
        missing = [i for i in register if i not in rec["ids"]]
        extra = [i for i in rec["ids"] if i not in register]
        if missing or extra:
            ck.fail(check, "%s missing=[%s] extra=[%s]" % (check, ", ".join(missing), ", ".join(extra)))
        else:
            ck.fail(check, "%s order differs from the register" % check)
    if rec["failed"]:
        ck.fail(check, "%s failed=[%s]" % (check, ", ".join(sorted(rec["failed"]))))
    c = rec["counts"]
    if c and (c["failures"] or c["errors"] or c["skipped"]) and not rec["failed"]:
        ck.fail(check, "%s counts %s" % (check, c))
    if header and pkg_dir is not None:
        ok, seen = header_ok(rec, pkg_dir)
        if not ok:
            ck.fail(check, "%s tested %s" % (check, seen))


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
    if g0(mode, ck) != "PASS":
        print("VERIFY FAILED: G0")
        return 1
    out_rel, d1_rel = "output/ch32/%s" % mode, "output/ch31/verify-ch32/%s" % mode
    out, d1out = pathlib.Path(out_rel).resolve(), pathlib.Path(d1_rel).resolve()
    if not str(out).endswith(out_rel) or not str(d1out).endswith(d1_rel):
        print("REFUSED: output folders %s %s" % (out, d1out))
        return 1
    for d in (out, d1out):
        shutil.rmtree(d, ignore_errors=True)
    (out / "tmp").mkdir(parents=True)
    (out / "no-tests").mkdir(parents=True)
    if v0(ck) != "PASS":
        print("VERIFY FAILED: V0")
        return 1
    hourly = console_script()
    pkg_dir = installed_package_dir()
    print("PACKAGE command %s; installed package folder %s" % (hourly, pkg_dir))
    # D1
    t0 = time.monotonic()
    d = subprocess.run([str(hourly), "--conf-dir", str(CONF), "--profile", MODE_PROFILE[mode], "--set",
                        "output_dir=%s" % d1_rel], text=True, capture_output=True, env=base_env())
    d_dur = time.monotonic() - t0
    jl = [ln for ln in d.stdout.splitlines() if ln.strip()]
    for ln in jl:
        print("DIRECT %s" % ln)
    print("exit=%d" % d.returncode)
    if mode == "mutation":
        if d.returncode != 1:
            ck.fail("D1", "D1 exit=%d expected 1" % d.returncode)
        if not jl or jl[-1] != MUTATION_LINE:
            ck.fail("D1", "D1 no CONTRACT FAILED line")
        if d1out.exists():
            ck.fail("D1", "D1 %s exists" % d1_rel)
        ck.close("D1")
        print("RECORDED D-run duration_s=%.1f" % d_dur)
        if ck.result["D1"] != "PASS":
            print("VERIFY FAILED: D1")
            return 1
        print("MUTATION OK")
        return 0
    if d.returncode != 0:
        ck.fail("D1", "D1 exit=%d" % d.returncode)
    for want in D1_LINES[mode]:
        if want not in jl:
            ck.fail("D1", "D1 missing line %r" % want)
    mpath = d1out / "run-manifest.json"
    printed = [ln.split("sha256=")[1] for ln in jl if ln.startswith("WROTE run-manifest.json sha256=")]
    if not mpath.is_file():
        ck.fail("D1", "D1 no run-manifest.json")
    elif not printed or sha256_file(mpath) != printed[0]:
        ck.fail("D1", "D1 manifest sha256 %s, printed %s" % (sha256_file(mpath), printed))
    else:
        print("D1 manifest %d bytes sha256=%s equal to the printed one" % (mpath.stat().st_size, sha256_file(mpath)))
    ck.close("D1")
    before = snapshot(out, d1out)
    runs = []
    if mode == "normal":
        ref = pytest_run("ref", out, SUITE / "tests")
        show(ref)
        judge_full(ck, "T1", ref, pkg_dir, REGISTER)
        if ref["tests"] != 28 and not ck.reasons.get("T1"):
            ck.fail("T1", "T1 tests=%s expected 28" % ref["tests"])
        ck.close("T1")
        hostile = pytest_run("hostile", out, SUITE / "tests", env_extra=HOSTILE)
        show(hostile)
        judge_full(ck, "T2", hostile, pkg_dir, REGISTER)
        ck.close("T2")
        sub = pytest_run("sub", out, SUITE / "tests", extra_args=["-m", "not spark"])
        show(sub)
        want_sub = [i for i in REGISTER if i not in SPARK]
        if sub["ids"] != want_sub:
            extra = [i for i in sub["ids"] if i not in want_sub]
            missing = [i for i in want_sub if i not in sub["ids"]]
            ck.fail("T3", "T3 ran %d: extra=[%s]%s" % (len(sub["ids"]), ", ".join(extra),
                                                       " missing=[%s]" % ", ".join(missing) if missing else ""))
        if sub["exit"] != 0 or sub["failed"]:
            ck.fail("T3", "T3 exit=%d failed=[%s]" % (sub["exit"], ", ".join(sorted(sub["failed"]))))
        ck.close("T3")
        runs += [ref, hostile, sub]
        survived = 0
        for m, want in DEFECTS.items():
            r = pytest_run(m, out, SUITE / "tests", defect=m)
            show(r, with_failed=True)
            runs.append(r)
            if not r["failed"]:
                ck.fail("X1", "X1 %s survived" % m)
                survived += 1
                continue
            if r["exit"] != 1 or (r["counts"] and r["counts"]["errors"]):
                ck.fail("X1", "X1 %s exit=%d errors=%s" % (m, r["exit"], r["counts"] and r["counts"]["errors"]))
            if r["failed"] != want:
                ck.fail("X1", "X1 %s missing=[%s] extra=[%s]" % (
                    m, ", ".join(sorted(want - r["failed"])), ", ".join(sorted(r["failed"] - want))))
        ck.close("X1", note=" (6 defects, %d survived)" % survived)
    else:
        none = pytest_run("none", out, out / "no-tests")
        show(none)
        runs.append(none)
        if none["exit"] == 5 and (none["tests"] or 0) == 0:
            for c in ("T1", "T2", "T3"):
                ck.close(c, inconclusive="no tests ran")
            ck.close("X1", inconclusive="no suite to plant defects in")
        else:
            for c in ("T1", "T2", "T3"):
                ck.fail(c, "%s empty folder exit=%d tests=%s" % (c, none["exit"], none["tests"]))
                ck.close(c)
            ck.close("X1", inconclusive="no suite to plant defects in")
    after = snapshot(out, d1out)
    for p in sorted(set(after) - set(before)):
        ck.fail("I1", "I1 added %s" % p)
    for p in sorted(set(before) - set(after)):
        ck.fail("I1", "I1 removed %s" % p)
    for p in sorted(set(before) & set(after)):
        if before[p] != after[p]:
            ck.fail("I1", "I1 changed %s" % p)
    caches = sorted(str(p) for p in SUITE.rglob(".pytest_cache"))
    for p in caches:
        ck.fail("I1", "I1 added %s" % p)
    ck.close("I1")
    # U1 (recorded only)
    try:
        print("RECORDED pluggy %s" % md.version("pluggy"))
    except md.PackageNotFoundError:
        print("RECORDED pluggy not installed")
    plugins = sorted(ep.name for ep in md.entry_points(group="pytest11"))
    print("RECORDED pytest11 entry-point plugins installed: %s" % (plugins or "none"))
    print("RECORDED D-run duration_s=%.1f" % d_dur)
    for r in runs:
        print("RECORDED %s duration_s=%.1f junit_time=%s hostname=%s timestamp=%s" % (
            r["label"], r["dur"], r.get("time"), r.get("hostname"), r.get("timestamp")))
    print("RECORDED %s/tests/__pycache__ exists: %s" % (SUITE, (SUITE / "tests" / "__pycache__").is_dir()))
    order = ["G0", "V0", "D1", "T1", "T2", "T3", "X1", "I1"]
    failed = [c for c in order if ck.result.get(c) == "FAIL"]
    inconc = [c for c in order if ck.result.get(c) == "INCONCLUSIVE"]
    if all(ck.result.get(c) == "PASS" for c in ("T1", "T2", "T3", "X1", "I1")):
        print("TESTS OK")
    if all(ck.result.get(c) == "PASS" for c in ("G0", "D1")):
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
