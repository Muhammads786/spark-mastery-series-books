"""Chapter 33 verification application (Section 33.4.2): the scheduled runner, replayed slot by slot.

It starts no Spark session itself and imports nothing from healix_pipeline or pyspark: it starts the runner as a
separate process for each step and judges what it printed and wrote. Order: G0, V0, C1, R1, O1, L1, A1, K1, J1,
Q1, W1, I1, U1.      python labs/ch33/verify_schedule.py [--empty | --mutation]
Exit 0 OK (mutation: Section 33.3's mutation expectations hold, after MUTATION OK), 1 failed, 2 bad arguments,
3 inconclusive.

Colab baseline (D-144, Plan v3 T-08): V0 checks the Python 3.13 series (the master's wording says 3.12; reported,
not edited). Everything else is Section 33.3's values, unchanged.
"""
import hashlib
import importlib.metadata as md
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import tomllib
from datetime import datetime

PYTHON_SERIES = "3.13"
RUNNER = pathlib.Path("labs/ch33/healix_runner.py")
LIVE = pathlib.Path("labs/ch33/schedule.toml")
RUNBOOK = pathlib.Path("labs/ch33/RUNBOOK.md")
WHEEL = pathlib.Path("wheelhouse/ch31/healix_pipeline-0.31.0-py3-none-any.whl")
CONF_DIR = "labs/ch31/healix-pipeline/conf"
USAGE = "usage: python labs/ch33/verify_schedule.py [--empty | --mutation]"
HOSTILE = {"HEALIX_CLINICS": "HX-CBD", "HEALIX_PROFILE": "prod"}
PLANTED = "held by another run\n"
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
B = "691abd8d78b8c3ee14020f3ff8612c6c5cd64a56cf342a668522322034a6ea6a"
E = "68e2e1000bf99e595a8955d91c223ed31313400eb7f9ab2bffb472e402b9b60c"
CONFIG_LINE = "CONFIG ERROR: shuffle_partitions: expected a positive integer, got '0'"
MUTATION_LINE = "CONTRACT FAILED: events-08-mutation.json:6 E30-0036 differs in [status] from events-07.json"
LOCKED, GATE = "another run holds the lock", "installed package is not the approved wheel"


def S(h, m=0):
    return "2026-04-08T%02d:%02d:00Z" % (h, m)


# Steps: (name, schedule, slot or None for --report, expected exit, expected stdout line or None, plant the lock).
# A None stdout line on a --report step means "REPORT <OUT>/state/REPORT.md sha256=<64 hex>"; P8 expects no stdout.
STEPS = {
    "normal": [("P1", "ok", S(2), 0, "RUN %s ok exit=0" % S(2), False),
               ("P2", "ok", S(2), 0, "RUN %s skipped exit=0" % S(2), False),
               ("P3", "ok", S(3), 1, "RUN %s locked exit=1" % S(3), True),
               ("P4", "ok", S(3), 0, "RUN %s ok exit=0" % S(3), False),
               ("P5", "bad-config", S(4), 1, "RUN %s failed exit=1" % S(4), False),
               ("P6", "ok", S(4), 0, "RUN %s ok exit=0" % S(4), False),
               ("P7", "wrong-wheel", S(5), 1, "RUN %s failed exit=1" % S(5), False),
               ("P8", "ok", S(5, 30), 2, "", False),
               ("P9", "ok", None, 0, None, False)],
    "empty": [("E1", "ok", S(2), 0, "RUN %s ok exit=0" % S(2), False), ("E2", "ok", None, 0, None, False)],
    "mutation": [("M1", "ok", S(2), 1, "RUN %s failed exit=1" % S(2), False), ("M2", "ok", None, 0, None, False)],
}
P8_STDERR = "SCHEDULE ERROR: %s is not on the schedule" % S(5, 30)
W = "<WHEEL>"


def rec(event, level, slot, **f):
    return dict(event=event, level=level, slot=slot, **f)


def run_ok(slot, attempt, rows, events, sha, resolved=None):
    out = [rec("start", "INFO", slot, attempt=attempt), rec("gate", "INFO", slot, version="0.31.0", wheel_sha256=W),
           rec("job", "INFO", slot, events=events, exit_code=0, manifest_sha256=sha, rows=rows)]
    if resolved:
        out.append(rec("resolved", "INFO", slot, code=resolved))
    return out + [rec("end", "INFO", slot, exit_code=0, status="ok")]


def run_failed(slot, code):
    return [rec("start", "INFO", slot, attempt=1), rec("gate", "INFO", slot, version="0.31.0", wheel_sha256=W),
            rec("job", "ERROR", slot, events=None, exit_code=code, manifest_sha256=None, rows=None)]


LOG = {
    "normal": (run_ok(S(2), 1, 96, 472, B)
               + [rec("skipped", "INFO", S(2), reason="done"), rec("end", "INFO", S(2), exit_code=0, status="skipped"),
                  rec("locked", "WARNING", S(3)), rec("alert", "ERROR", S(3), code="LOCKED"),
                  rec("end", "ERROR", S(3), exit_code=1, status="locked")]
               + run_ok(S(3), 1, 96, 472, B, "LOCKED")
               + run_failed(S(4), 2)
               + [rec("alert", "ERROR", S(4), code="CONFIG"), rec("end", "ERROR", S(4), exit_code=1, status="failed")]
               + run_ok(S(4), 2, 96, 472, B, "CONFIG")
               + [rec("start", "INFO", S(5), attempt=1),
                  rec("gate_refused", "ERROR", S(5), version="0.31.0", wheel_sha256=W),
                  rec("alert", "ERROR", S(5), code="GATE"), rec("end", "ERROR", S(5), exit_code=1, status="failed"),
                  rec("report", "INFO", None, open_alerts=1, slots=4,
                      sha256="02f0a99cc7144d9e209e17e706613da42d455edad747c47f849949646296d903")]),
    "empty": (run_ok(S(2), 1, 0, 0, E)
              + [rec("report", "INFO", None, open_alerts=0, slots=1,
                     sha256="c208f013e6170902cc7a8f2458008f1d62f74e33225d96617c6d421a23c89d2e")]),
    "mutation": (run_failed(S(2), 1)
                 + [rec("alert", "ERROR", S(2), code="CONTRACT"), rec("end", "ERROR", S(2), exit_code=1, status="failed"),
                    rec("report", "INFO", None, open_alerts=1, slots=1,
                        sha256="4b766d9ef4f750ed3c6305d8f20f029730828f2ef84a513ef2700966742d2802")]),
}


def alert(action, code, slot, detail=None):
    d = {"action": action, "code": code, "slot": slot}
    if detail is not None:
        d["detail"] = detail
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


ALERTS = {
    "normal": [alert("raised", "LOCKED", S(3), LOCKED), alert("resolved", "LOCKED", S(3)),
               alert("raised", "CONFIG", S(4), CONFIG_LINE), alert("resolved", "CONFIG", S(4)),
               alert("raised", "GATE", S(5), GATE)],
    "empty": [],
    "mutation": [alert("raised", "CONTRACT", S(2), MUTATION_LINE)],
}
RECORDS = {
    "normal": {"2026-04-08T0200Z.json": (224, "abd891346c50b70a768d66038bb1c4bb691e0f49ab5421dc3d96831bd0e55777"),
               "2026-04-08T0300Z.json": (224, "264b92b3c3ea8a88726703528771ab702cd40e4c23f3bb22764c3e4df87d430a"),
               "2026-04-08T0400Z.json": (224, "5019e51083f792e44ce589fd5b6bf6387c113dc9e4a8725140c565c00cf8098b"),
               "2026-04-08T0500Z.json": (174, "25b778c8d0121ef9733ba061504f3c78072c218862e8bcc34ccdc3f2e1b46461")},
    "empty": {"2026-04-08T0200Z.json": (221, "3fa3406eb0c09556df939cbf504f9785131cfda027e20654c59cee9a4b92a5bf")},
    "mutation": {"2026-04-08T0200Z.json": (175, "cb7f420bc5bcc47393d1e04bf77301aa5bceb3a3c413b4d8247f7dce4bfd0472")},
}
JOB_DIRS = {"normal": ["2026-04-08T0200Z", "2026-04-08T0300Z", "2026-04-08T0400Z"], "empty": None, "mutation": []}
REPORT = {"normal": (553, "02f0a99cc7144d9e209e17e706613da42d455edad747c47f849949646296d903"),
          "empty": (296, "c208f013e6170902cc7a8f2458008f1d62f74e33225d96617c6d421a23c89d2e"),
          "mutation": (420, "4b766d9ef4f750ed3c6305d8f20f029730828f2ef84a513ef2700966742d2802")}
SCHEDULE_KEYS = {"schedule": {"first_slot", "every_minutes", "state_dir"},
                 "job": {"conf_dir", "profile", "output_root", "sets"},
                 "approved": {"package_version", "wheel_sha256"}}
HEADINGS = ["## What runs, and when", "## How to tell it worked", "## Alerts and what to do",
            "## Re-running a slot", "## Changing the wheel"]
CODES = ["LOCKED", "GATE", "CONFIG", "CONTRACT", "JOB"]
HAND = "labs/ch33/healix_runner.py --schedule labs/ch33/schedule.toml --slot"
BANNED = re.compile(r"\b(fast|faster|quick|quickly|slow|slower|speed|seconds)\b", re.IGNORECASE)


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


def sha256(data):
    return hashlib.sha256(data).hexdigest()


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
        if (n, sha256(data)) != FILES[p]:
            print("G0 FAIL: %s lines=%d or sha256 differs" % (p, n))
            ck.reasons.setdefault("G0", []).append(p)
        else:
            match += 1
    print("INPUTS %d files; %d lines; %d match Chapters 29 and 30" % (len(paths), lines, match))
    return ck.close("G0")


def v0(ck, wheel_sha):
    py = sys.version.split()[0]
    print("PYTHON %s" % py)
    if not py.startswith(PYTHON_SERIES + "."):
        ck.fail("V0", "V0 python %s expected %s.x (D-144)" % (py, PYTHON_SERIES))
    try:
        got = md.version("pyspark")
    except md.PackageNotFoundError:
        got = "not installed"
    print("PYSPARK %s" % got)
    if got != "4.1.1":
        ck.fail("V0", "V0 pyspark %s expected 4.1.1" % got)
    try:
        version = md.version("healix-pipeline")
        du = json.loads(md.distribution("healix-pipeline").read_text("direct_url.json") or "{}")
    except md.PackageNotFoundError:
        version, du = None, {}
    archive = du.get("archive_info")
    have = archive.get("hash") if isinstance(archive, dict) else None
    shown = have.split("=", 1)[1][:8] if isinstance(have, str) and "=" in have else "-"
    print("HEALIX-PIPELINE %s (wheel sha256=%s\u2026)" % (version, shown))
    if version != "0.31.0":
        ck.fail("V0", "V0 healix-pipeline %s expected 0.31.0" % version)
    elif not isinstance(archive, dict) or "dir_info" in du:
        ck.fail("V0", "V0 healix-pipeline not installed from a wheel: direct_url.json keys %s" % sorted(du))
    elif wheel_sha is None:
        ck.fail("V0", "V0 %s missing" % WHEEL)
    elif have != "sha256=" + wheel_sha:
        ck.fail("V0", "V0 archive_info.hash %s is not sha256= the SHA-256 of %s" % (have, WHEEL))
    return ck.close("V0"), version


def c1(ck, version, wheel_sha):
    try:
        with open(LIVE, "rb") as fh:
            s = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        ck.fail("C1", "C1 %s unreadable: %s" % (LIVE, exc))
        return ck.close("C1")
    if set(s) != set(SCHEDULE_KEYS):
        ck.fail("C1", "C1 tables %s expected %s" % (sorted(s), sorted(SCHEDULE_KEYS)))
        return ck.close("C1")
    for table, names in SCHEDULE_KEYS.items():
        if not isinstance(s[table], dict) or set(s[table]) != names:
            ck.fail("C1", "C1 [%s] keys %s expected %s" % (table, sorted(s[table]), sorted(names)))
    if ck.reasons.get("C1"):
        return ck.close("C1")
    first = s["schedule"]["first_slot"]
    try:
        datetime.strptime(first, "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError):
        ck.fail("C1", "C1 first_slot %r is not a slot" % (first,))
    want = [("schedule", "every_minutes", 60), ("schedule", "state_dir", "output/ch33/live/state"),
            ("job", "output_root", "output/ch31/ch33/live"), ("job", "profile", "test"), ("job", "sets", []),
            ("approved", "package_version", version), ("approved", "wheel_sha256", wheel_sha)]
    for table, name, value in want:
        got = s[table][name]
        if got != value or type(got) is not type(value):
            ck.fail("C1", "C1 %s %r expected %r" % (name, got, value))
    return ck.close("C1")


def schedule_text(mode, profile, wheel, sets):
    return ("[schedule]\nfirst_slot = \"%s\"\nevery_minutes = 60\nstate_dir = \"output/ch33/%s/state\"\n\n"
            "[job]\nconf_dir = \"%s\"\nprofile = \"%s\"\noutput_root = \"output/ch31/ch33/%s\"\nsets = [%s]\n\n"
            "[approved]\npackage_version = \"0.31.0\"\nwheel_sha256 = \"%s\"\n"
            % (S(2), mode, CONF_DIR, profile, mode, sets, wheel))


def snapshot(out, jout):
    snap = {}
    root = pathlib.Path("output")
    if not root.is_dir():
        return snap
    for p in root.rglob("*"):
        rp = p.resolve()
        if rp == out or out in rp.parents or rp == jout or jout in rp.parents:
            continue
        if p.is_file():
            st = p.stat()
            snap[str(p)] = (st.st_size, st.st_mtime_ns)
    return snap


def w1(ck):
    if not RUNBOOK.is_file():
        ck.fail("W1", "W1 %s missing" % RUNBOOK)
        return ck.close("W1")
    text = RUNBOOK.read_text(encoding="utf-8")
    h2 = [line.rstrip() for line in text.splitlines() if line.startswith("## ")]
    if h2 != HEADINGS:
        ck.fail("W1", "W1 second-level headings %s expected %s" % (h2, HEADINGS))
    for code in CODES:
        if code not in text:
            ck.fail("W1", "W1 alert code %s not covered" % code)
    for word in ("exit 0", "exit 1", "exit 2"):
        if word not in text:
            ck.fail("W1", "W1 %r missing" % word)
    if HAND not in text:
        ck.fail("W1", "W1 the hand command %r missing" % HAND)
    found = sorted({m.group(0).lower() for m in BANNED.finditer(text)})
    if found:
        ck.fail("W1", "W1 duration or speed words %s" % found)
    return ck.close("W1")


def main(argv):
    if argv not in ([], ["--empty"], ["--mutation"]):
        print(USAGE, file=sys.stderr)
        return 2
    mode = {"--empty": "empty", "--mutation": "mutation"}.get(argv[0] if argv else "", "normal")
    ck = Checks()
    if g0(mode, ck) != "PASS":
        print("VERIFY FAILED: G0")
        return 1
    out_rel, jout_rel = "output/ch33/%s" % mode, "output/ch31/ch33/%s" % mode
    out, jout = pathlib.Path(out_rel).resolve(), pathlib.Path(jout_rel).resolve()
    if not (str(out).endswith("/" + out_rel) and str(jout).endswith("/" + jout_rel)):
        print("REFUSED: %s or %s is not where it should be" % (out, jout))
        return 1
    for d in (out, jout):
        if d.exists():
            shutil.rmtree(d)
    (out / "schedules").mkdir(parents=True)
    wheel_sha = sha256(WHEEL.read_bytes()) if WHEEL.is_file() else None
    status, version = v0(ck, wheel_sha)
    if status != "PASS":
        print("VERIFY FAILED: V0")
        return 1
    c1(ck, version, wheel_sha)
    profile = MODE_PROFILE[mode]
    sched = {"ok": schedule_text(mode, profile, wheel_sha, ""),
             "bad-config": schedule_text(mode, profile, wheel_sha, '"shuffle_partitions=0"'),
             "wrong-wheel": schedule_text(mode, profile, "0" * 64, "")}
    for name, text in sched.items():
        (out / "schedules" / ("%s.toml" % name)).write_text(text, encoding="utf-8", newline="\n")
    before = snapshot(out, jout)
    env = {k: v for k, v in os.environ.items() if not k.startswith("HEALIX_")}
    env.update(HOSTILE)
    env["TZ"] = "Australia/Sydney"
    state = out / "state"
    lock = state / "lock"
    results, durations = [], []
    for name, sch, slot, _, _, plant in STEPS[mode]:
        cmd = [sys.executable, str(RUNNER), "--schedule", "%s/schedules/%s.toml" % (out_rel, sch)]
        cmd += ["--slot", slot] if slot else ["--report"]
        if plant:
            state.mkdir(parents=True, exist_ok=True)
            lock.write_text(PLANTED, encoding="utf-8", newline="\n")
        t0 = time.monotonic()
        p = subprocess.run(cmd, env=env, capture_output=True, text=True)
        durations.append((name, time.monotonic() - t0))
        if plant:
            kept = lock.is_file() and lock.read_text(encoding="utf-8") == PLANTED
            if lock.exists():
                lock.unlink()
            lock_note = ("kept" if kept else "removed")
        else:
            lock_note = "left" if lock.exists() else "none"
        out_lines = p.stdout.splitlines()
        results.append((name, p.returncode, out_lines, p.stderr.splitlines(), lock_note))
        print("STEP %s exit=%d %s" % (name, p.returncode, out_lines[0] if out_lines else "-"))
    # R1
    report_line = None
    for (name, _, slot, want_exit, want_line, _), (_, code, out_lines, err_lines, _) in zip(STEPS[mode], results):
        if code != want_exit:
            ck.fail("R1", "R1 %s exit=%d" % (name, code))
        if slot is None:
            pattern = r"REPORT %s/state/REPORT\.md sha256=[0-9a-f]{64}" % re.escape(out_rel)
            found = [line for line in out_lines if re.fullmatch(pattern, line)]
            report_line = found[0] if len(found) == 1 else None      # Q1 judges the value it printed
            if not (len(out_lines) == 1 and report_line == out_lines[0]):
                ck.fail("R1", "R1 %s stdout %s" % (name, out_lines[0] if out_lines else "(nothing)"))
        else:
            want = [want_line] if want_line else []
            if out_lines != want:
                n = next(i for i in range(max(len(out_lines), len(want))) if out_lines[i:i + 1] != want[i:i + 1])
                ck.fail("R1", "R1 %s stdout %s" % (name, out_lines[n] if n < len(out_lines) else "(nothing)"))
            if name == "P8" and err_lines != [P8_STDERR]:
                ck.fail("R1", "R1 P8 stderr %s" % (err_lines[0] if err_lines else "(nothing)"))
    ck.close("R1")
    # O1
    if mode == "normal":
        for name, _, _, _, lock_note in results:
            planted = name == "P3"
            if planted and lock_note != "kept":
                ck.fail("O1", "O1 %s lock removed" % name)
            elif not planted and lock_note == "left":
                ck.fail("O1", "O1 %s lock left" % name)
        ck.close("O1")
    elif mode == "empty":
        ck.close("O1", inconclusive="no step plants a lock")
    # S8 read-backs and L1
    log_path = state / "runner.log.jsonl"
    raw = log_path.read_text(encoding="utf-8").splitlines() if log_path.is_file() else []
    records, ts = [], []
    for n, line in enumerate(raw, 1):
        try:
            d = json.loads(line)
        except ValueError:
            ck.fail("L1", "L1 record %d is not JSON" % n)
            break
        if not isinstance(d, dict) or list(d) != sorted(d):
            ck.fail("L1", "L1 record %d keys not sorted" % n)
            break
        t = d.pop("ts", None)
        if not (isinstance(t, str) and t.endswith("Z")):
            ck.fail("L1", "L1 record %d ts %r" % (n, t))
            break
        ts.append(t)
        if "wheel_sha256" in d:
            d["wheel_sha256"] = W if d["wheel_sha256"] == "sha256=%s" % wheel_sha else d["wheel_sha256"]
        records.append(d)
    want_log = LOG[mode]
    if not ck.reasons.get("L1"):
        if len(records) != len(want_log):
            ck.fail("L1", "L1 %d records, expected %d" % (len(records), len(want_log)))
        else:
            for n, (got, want) in enumerate(zip(records, want_log), 1):
                if got != want:
                    ck.fail("L1", "L1 record %d %s" % (n, json.dumps(got, sort_keys=True)))
                    break
    ck.close("L1", note=" (%d records)" % len(records))
    # A1
    ap = state / "alerts.jsonl"
    alines = ap.read_text(encoding="utf-8").splitlines() if ap.is_file() else []
    if alines != ALERTS[mode]:
        n = next((i for i, (a, b) in enumerate(zip(alines, ALERTS[mode]), 1) if a != b),
                 min(len(alines), len(ALERTS[mode])) + 1)
        ck.fail("A1", "A1 line %d" % n)
    opened = 0
    for line in alines:
        try:
            opened += 1 if json.loads(line).get("action") == "raised" else -1
        except (ValueError, AttributeError):
            pass
    ck.close("A1", note=" (%d lines; %d open)" % (len(alines), opened))
    # K1
    runs = state / "runs"
    got_runs = {p.name: p.read_bytes() for p in sorted(runs.glob("*"))} if runs.is_dir() else {}
    want_runs = RECORDS[mode]
    for name in sorted(set(want_runs) - set(got_runs)):
        ck.fail("K1", "K1 %s missing" % name)
    for name in sorted(set(got_runs) - set(want_runs)):
        ck.fail("K1", "K1 %s extra" % name)
    for name in sorted(set(got_runs) & set(want_runs)):
        data = got_runs[name]
        if (len(data), sha256(data)) != want_runs[name]:
            ck.fail("K1", "K1 %s %d bytes sha256=%s" % (name, len(data), sha256(data)))
    ck.close("K1", note=" (%d records)" % len(got_runs))
    # J1
    folders = sorted(p.name for p in jout.iterdir() if p.is_dir()) if jout.is_dir() else []
    job_sha = {}
    for f in folders:
        m = jout / f / "run-manifest.json"
        job_sha[f] = sha256(m.read_bytes()) if m.is_file() else None
    if JOB_DIRS[mode] is None:
        ck.close("J1", inconclusive="an empty table agrees with any counting")
    else:
        for k in sorted(set(JOB_DIRS[mode]) - set(folders)):
            ck.fail("J1", "J1 missing %s" % k)
        for k in sorted(set(folders) - set(JOB_DIRS[mode])):
            ck.fail("J1", "J1 extra %s" % k)
        for k in sorted(set(folders) & set(JOB_DIRS[mode])):
            said = None
            try:
                said = json.loads(got_runs.get(k + ".json", b"{}")).get("manifest_sha256")
            except ValueError:
                pass
            if job_sha[k] != B or said != job_sha[k]:
                ck.fail("J1", "J1 %s manifest %s\u2026" % (k, (job_sha[k] or "none")[:8]))
        ck.close("J1", note=" (%d folders)" % len(folders))
    # Q1
    rp = state / "REPORT.md"
    if not rp.is_file():
        ck.fail("Q1", "Q1 %s/state/REPORT.md missing" % out_rel)
    else:
        data = rp.read_bytes()
        got = sha256(data)
        if (len(data), got) != REPORT[mode] or report_line is None or not report_line.endswith("sha256=" + got):
            ck.fail("Q1", "Q1 sha256=%s" % got)
    ck.close("Q1")
    if mode != "mutation":
        w1(ck)
    # I1
    after = snapshot(out, jout)
    for p in sorted(set(after) - set(before)):
        ck.fail("I1", "I1 added %s" % p)
    for p in sorted(set(before) - set(after)):
        ck.fail("I1", "I1 removed %s" % p)
    for p in sorted(set(before) & set(after)):
        if before[p] != after[p]:
            ck.fail("I1", "I1 changed %s" % p)
    ck.close("I1")
    # U1: recorded only, never judged
    for t in ts:
        print("RECORDED ts %s" % t)
    logs = state / "logs"
    for p in sorted(logs.glob("*.stderr")) if logs.is_dir() else []:
        print("RECORDED %s %d bytes" % (p.name, p.stat().st_size))
    for name, d in durations:
        print("RECORDED %s duration_s=%.1f" % (name, d))
    order = ["G0", "V0", "C1", "R1", "O1", "L1", "A1", "K1", "J1", "Q1", "W1", "I1"]
    failed = [c for c in order if ck.result.get(c) == "FAIL"]
    if mode == "mutation":
        if not failed:
            print("MUTATION OK")
            return 0
        print("VERIFY FAILED: %s" % ", ".join(failed))
        return 1
    if all(ck.result.get(c) == "PASS" for c in ("C1", "R1", "O1", "L1", "A1", "K1", "Q1")):
        print("SCHEDULE OK")
    if all(ck.result.get(c) == "PASS" for c in ("G0", "J1")):
        print("BUSINESS OK")
    if ck.result.get("W1") == "PASS":
        print("DOCS OK")
    inconclusive = [c for c in order if ck.result.get(c) == "INCONCLUSIVE"]
    if failed:
        print("VERIFY FAILED: %s" % ", ".join(failed))
        return 1
    if inconclusive:
        print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
        return 3
    print("VERIFY OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
