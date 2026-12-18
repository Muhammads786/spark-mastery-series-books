"""Chapter 33 reference runner: one slot of the Healix hourly job per call, or the report (Section 33.5).

    python labs/ch33/healix_runner.py --schedule <schedule.toml> (--slot YYYY-MM-DDTHH:MM:SSZ | --report)

Standard library only. It never imports pyspark or healix_pipeline, and writes nothing outside the schedule's
state_dir; the job (Chapter 31's healix-hourly, started as a separate process) writes its own output folder.
Standard output carries exactly one line per call: RUN <slot> <status> exit=<n>, or REPORT <path> sha256=<hex>.
"""
import argparse
import hashlib
import json
import logging
import os
import subprocess
import sys
import tomllib
from datetime import datetime, timedelta, timezone
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

LOG = logging.getLogger("healix.runner")
KEYS = {"schedule": {"first_slot", "every_minutes", "state_dir"},
        "job": {"conf_dir", "profile", "output_root", "sets"},
        "approved": {"package_version", "wheel_sha256"}}
DASH, DOTS = "\u2014", "\u2026"


def hourly_command():
    """The healix-hourly script installed with the package (from its RECORD); else the one next to sys.executable.
    On a virtual environment both are the same file; on Colab pip puts scripts in /usr/local/bin while
    sys.executable is /usr/bin/python3, so the RECORD is the reliable source."""
    try:
        for f in distribution("healix-pipeline").files or []:
            if f.name == "healix-hourly" and f.parent.name == "bin":
                p = Path(f.locate()).resolve()
                if p.is_file():
                    return p
    except PackageNotFoundError:
        pass
    return Path(sys.executable).parent / "healix-hourly"


HOURLY = hourly_command()


class ScheduleError(Exception):
    pass


def utc(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def text_slot(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def key(slot):
    return slot[:13] + slot[14:16] + "Z"


def canon(d):
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def load_schedule(path):
    try:
        with open(path, "rb") as fh:
            s = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ScheduleError(f"cannot read {path}: {exc}")
    if set(s) != set(KEYS):
        raise ScheduleError(f"tables {sorted(s)}, expected {sorted(KEYS)}")
    for table, names in KEYS.items():
        if not isinstance(s[table], dict) or set(s[table]) != names:
            raise ScheduleError(f"[{table}] keys {sorted(s[table])}, expected {sorted(names)}")
    try:
        utc(s["schedule"]["first_slot"])
    except (TypeError, ValueError):
        raise ScheduleError(f"first_slot {s['schedule']['first_slot']!r} is not YYYY-MM-DDTHH:MM:SSZ")
    every = s["schedule"]["every_minutes"]
    if isinstance(every, bool) or not isinstance(every, int) or every < 1:
        raise ScheduleError(f"every_minutes: expected a positive integer, got {every!r}")
    for table, name in (("schedule", "state_dir"), ("job", "conf_dir"), ("job", "profile"), ("job", "output_root"),
                        ("approved", "package_version"), ("approved", "wheel_sha256")):
        if not isinstance(s[table][name], str) or not s[table][name]:
            raise ScheduleError(f"{name}: expected a non-empty string")
    if not isinstance(s["job"]["sets"], list) or not all(isinstance(x, str) for x in s["job"]["sets"]):
        raise ScheduleError("sets: expected a list of key=value strings")
    return s


def check_slot(s, slot):
    try:
        t = utc(slot)
    except ValueError:
        raise ScheduleError(f"slot {slot!r} is not YYYY-MM-DDTHH:MM:SSZ")
    step = timedelta(minutes=s["schedule"]["every_minutes"])
    gap = t - utc(s["schedule"]["first_slot"])
    if gap < timedelta(0) or gap % step:
        raise ScheduleError(f"{slot} is not on the schedule")


# ---- logging (Section 33.5.6)
class JsonLines(logging.Formatter):
    def format(self, record):
        d = {"event": record.getMessage(), "level": record.levelname,
             "ts": datetime.fromtimestamp(record.created, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")}
        d.update(getattr(record, "fields", {}))
        return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def log(level, event, slot, **fields):
    LOG.log(level, event, extra={"fields": {"slot": slot, **fields}})


def open_log(state):
    handler = logging.FileHandler(state / "runner.log.jsonl", encoding="utf-8")   # appends
    handler.setFormatter(JsonLines())
    LOG.handlers[:] = [handler]
    LOG.setLevel(logging.INFO)
    LOG.propagate = False


def finish(slot, status, code):
    log(logging.INFO if code == 0 else logging.ERROR, "end", slot, status=status, exit_code=code)
    print(f"RUN {slot} {status} exit={code}")
    return code


# ---- alerts (Section 33.5.7)
def alerts(state):
    path = state / "alerts.jsonl"
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def open_alerts(state):
    still = []
    for a in alerts(state):
        if a["action"] == "raised":
            still.append(a)
        else:
            still = [b for b in still if (b["slot"], b["code"]) != (a["slot"], a["code"])]
    return still


def append_alert(state, d):
    with open(state / "alerts.jsonl", "a", encoding="utf-8", newline="\n") as fh:
        fh.write(canon(d) + "\n")


def raise_alert(state, slot, code, detail):
    append_alert(state, {"action": "raised", "code": code, "detail": detail, "slot": slot})
    log(logging.ERROR, "alert", slot, code=code)


def resolve(state, slot):
    for a in open_alerts(state):
        if a["slot"] == slot:
            append_alert(state, {"action": "resolved", "code": a["code"], "slot": slot})
            log(logging.INFO, "resolved", slot, code=a["code"])


# ---- the lock (Section 33.5.3)
def run_slot(s, state, slot):
    lock = state / "lock"
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)   # fails if the file exists
    except FileExistsError:
        log(logging.WARNING, "locked", slot)
        raise_alert(state, slot, "LOCKED", "another run holds the lock")
        return finish(slot, "locked", 1)            # someone else's lock: never touch it
    try:
        os.write(fd, slot.encode())
        os.close(fd)
        return run_locked(s, state, slot)
    finally:
        lock.unlink()                                # ours: released on every path


# ---- the run (Sections 33.5.2, 33.5.4, 33.5.5)
def record_path(state, slot):
    return state / "runs" / f"{key(slot)}.json"


def write_record(state, rec):
    record_path(state, rec["slot"]).write_text(canon(rec) + "\n", encoding="utf-8", newline="\n")


def installed():
    try:
        dist = distribution("healix-pipeline")
    except PackageNotFoundError:
        return None, None
    info = json.loads(dist.read_text("direct_url.json") or "{}")
    return dist.version, info.get("archive_info", {}).get("hash")


def run_job(s, state, slot, attempt):
    env = {k: v for k, v in os.environ.items() if not k.startswith("HEALIX_")}
    job = s["job"]
    cmd = [str(HOURLY), "--conf-dir", job["conf_dir"], "--profile", job["profile"]]
    for item in job["sets"]:
        cmd += ["--set", item]
    cmd += ["--set", f"output_dir={job['output_root']}/{key(slot)}"]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True)
    (state / "logs" / f"{key(slot)}-{attempt}.stderr").write_text(p.stderr, encoding="utf-8")
    return p.returncode, p.stdout.splitlines(), p.stderr.splitlines()


def facts(out_lines):
    """rows, events, manifest SHA-256 from the job's HOURLY and WROTE lines (None when absent)."""
    rows = events = sha = None
    for line in out_lines:
        if line.startswith("HOURLY ") and " rows, total " in line:
            a, b = line[len("HOURLY "):].split(" rows, total ")
            rows, events = int(a), int(b)
        elif line.startswith("WROTE run-manifest.json sha256="):
            sha = line.split("sha256=", 1)[1]
    return rows, events, sha


def fail(state, slot, rec, code, detail):
    rec.update(status="failed", alert=code)
    write_record(state, rec)
    raise_alert(state, slot, code, detail)
    return finish(slot, "failed", 1)


def run_locked(s, state, slot):
    prev_path = record_path(state, slot)
    prev = json.loads(prev_path.read_text(encoding="utf-8")) if prev_path.is_file() else None
    if prev and prev["status"] == "ok":
        log(logging.INFO, "skipped", slot, reason="done")
        return finish(slot, "skipped", 0)
    attempt = prev["attempt"] + 1 if prev else 1
    log(logging.INFO, "start", slot, attempt=attempt)
    version, wheel = installed()
    rec = {"alert": None, "attempt": attempt, "events": None, "job_exit_code": None, "manifest_sha256": None,
           "package_version": version, "rows": None, "slot": slot, "status": None}
    approved = s["approved"]
    if version != approved["package_version"] or wheel != "sha256=" + approved["wheel_sha256"]:
        log(logging.ERROR, "gate_refused", slot, version=version, wheel_sha256=wheel)
        return fail(state, slot, rec, "GATE", "installed package is not the approved wheel")
    log(logging.INFO, "gate", slot, version=version, wheel_sha256=wheel)
    code, out, err = run_job(s, state, slot, attempt)
    rows, events, sha = facts(out) if code == 0 else (None, None, None)
    rec.update(job_exit_code=code, rows=rows, events=events, manifest_sha256=sha)
    log(logging.INFO if code == 0 else logging.ERROR, "job", slot,
        exit_code=code, rows=rows, events=events, manifest_sha256=sha)
    if code == 0 and sha:
        rec["status"] = "ok"
        write_record(state, rec)
        resolve(state, slot)
        return finish(slot, "ok", 0)
    if code == 2:
        return fail(state, slot, rec, "CONFIG", err[0] if err else "exit 2")
    contract = [line for line in out if line.startswith("CONTRACT FAILED: ")]
    if code == 1 and contract:
        return fail(state, slot, rec, "CONTRACT", contract[0])
    return fail(state, slot, rec, "JOB", f"exit {code}")


# ---- the report (Section 33.5.8)
def short(sha):
    return f"{sha[:8]}{DOTS}{sha[-4:]}" if sha else DASH


def report(s, state):
    records = {}
    for p in sorted((state / "runs").glob("*.json")):
        r = json.loads(p.read_text(encoding="utf-8"))
        records[r["slot"]] = r
    known = set(records) | {a["slot"] for a in alerts(state)}
    first, step = utc(s["schedule"]["first_slot"]), timedelta(minutes=s["schedule"]["every_minutes"])
    slots = []
    if known:
        last, t = max(utc(x) for x in known), first
        while t <= last:
            slots.append(text_slot(t))
            t += step
    out = ["# Healix hourly job: schedule report", "",
           f"Schedule: every {s['schedule']['every_minutes']} minutes from {s['schedule']['first_slot']}; "
           f"profile {s['job']['profile']}; approved package {s['approved']['package_version']}", "",
           "| Slot (UTC) | Status | Attempts | Rows | Events | Manifest |", "|---|---|---|---|---|---|"]
    for slot in slots:
        r = records.get(slot)
        if r is None:
            out.append(f"| {slot} | missed | 0 | {DASH} | {DASH} | {DASH} |")
            continue
        rows = DASH if r["rows"] is None else r["rows"]
        events = DASH if r["events"] is None else r["events"]
        out.append(f"| {slot} | {r['status']} | {r['attempt']} | {rows} | {events} | {short(r['manifest_sha256'])} |")
    still = open_alerts(state)
    out += ["", f"Open alerts: {len(still)}"] + [f"- {a['slot']} {a['code']}: {a['detail']}" for a in still]
    data = ("\n".join(out) + "\n").encode("utf-8")
    (state / "REPORT.md").write_bytes(data)
    sha = hashlib.sha256(data).hexdigest()
    log(logging.INFO, "report", None, slots=len(slots), open_alerts=len(still), sha256=sha)
    print(f"REPORT {s['schedule']['state_dir']}/REPORT.md sha256={sha}")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(prog="healix_runner.py")
    ap.add_argument("--schedule", required=True)
    which = ap.add_mutually_exclusive_group(required=True)
    which.add_argument("--slot")
    which.add_argument("--report", action="store_true")
    args = ap.parse_args(argv)
    try:
        s = load_schedule(args.schedule)
        if args.slot is not None:
            check_slot(s, args.slot)
    except ScheduleError as exc:
        print(f"SCHEDULE ERROR: {exc}", file=sys.stderr)
        return 2
    state = Path(s["schedule"]["state_dir"])
    (state / "runs").mkdir(parents=True, exist_ok=True)
    (state / "logs").mkdir(parents=True, exist_ok=True)
    open_log(state)
    if args.report:
        return report(s, state)
    return run_slot(s, state, args.slot)


if __name__ == "__main__":
    sys.exit(main())
