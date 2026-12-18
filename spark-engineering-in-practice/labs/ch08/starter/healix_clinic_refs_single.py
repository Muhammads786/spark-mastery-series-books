"""Healix Chapter 8: follow labelled action A6 to the task receiving the most shuffle records.

Exercise b1-hx-ch08-ex01 (spec v4), chapter Draft v5 Section 8.4.2 (S1-S12).
Wave 2 session S01 pack (D-142; Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root:
    python labs/ch08/healix_clinic_refs.py [--empty | --mutation] [--pause]
Exit codes: 0 OK, 1 any FAIL, 2 usage (before Spark starts), 3 INCONCLUSIVE.
Assertions are counts, sums, schemas, ordered rows, plan facts only. Durations
are printed and recorded, never asserted. No speed claim is made.
"""
import contextlib
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch08-ui"
INPUTS = {
    "normal": "data/healix/ch08/appointments.csv",
    "empty": "data/healix/ch08/appointments_empty.csv",
    "mutation": "output/ch08/mutation/appointments_m1.csv",
}
LOOKUP_PATH = "data/healix/ch08/facilities.csv"
STATUSES = ("booked", "attended", "did_not_attend", "cancelled", "rescheduled")
EXPECTED_TZ = "Australia/Sydney"

EXPECTED_DAILY = [
    ("2026-03-16", "HX-BLK", 1029), ("2026-03-16", "HX-CBD", 8229), ("2026-03-16", "HX-PAR", 1029),
    ("2026-03-17", "HX-BLK", 1029), ("2026-03-17", "HX-CBD", 8228), ("2026-03-17", "HX-PAR", 1028),
    ("2026-03-18", "HX-BLK", 1028), ("2026-03-18", "HX-CBD", 8229), ("2026-03-18", "HX-PAR", 1029),
    ("2026-03-19", "HX-BLK", 1029), ("2026-03-19", "HX-CBD", 8228), ("2026-03-19", "HX-PAR", 1029),
    ("2026-03-20", "HX-BLK", 1028), ("2026-03-20", "HX-CBD", 8223), ("2026-03-20", "HX-PAR", 1028),
]
EXPECTED_SUMMARY = [
    ("HX-BLK", 5143, "A8-00008", "A8-59998", 5143),
    ("HX-CBD", 41137, "A8-00001", "A8-59996", 41137),
    ("HX-PAR", 5143, "A8-00009", "A8-59999", 5143),
]
MUTATION_DAILY = [
    ("2026-03-16", "HX-BLK", 1029), ("2026-03-16", "HX-CBD", 8229), ("2026-03-16", "HX-PAR", 1029),
    ("2026-03-17", "HX-BLK", 1029), ("2026-03-17", "HX-CBD", 8228), ("2026-03-17", "HX-PAR", 1028),
    ("2026-03-18", "HX-BLK", 1028), ("2026-03-18", "HX-CBD", 8229), ("2026-03-18", "HX-PAR", 1029),
    ("2026-03-19", "HX-BLK", 1029), ("2026-03-19", "HX-CBD", 8228), ("2026-03-19", "HX-PAR", 1029),
    ("2026-03-20", "HX-BLK", 1028), ("2026-03-20", "HX-CBD", 8224), ("2026-03-20", "HX-PAR", 1027),
]
MUTATION_SUMMARY = [
    ("HX-BLK", 5143, "A8-00008", "A8-59998", 5143),
    ("HX-CBD", 41138, "A8-00001", "A8-59999", 41138),
    ("HX-PAR", 5142, "A8-00009", "A8-29999", 5142),
]
EXPECTED_TOTALS = (60000, 51423, 8571, 6)  # input, bookings, cancelled, missing_facility
EXPECTED_SHUFFLE_RECORDS = 51423           # U2: window stage shuffle-read records (= J1 joined)
EXPECTED_WINDOW_TASKS = 4                  # U3: spark.sql.shuffle.partitions set in S4
U4_THRESHOLD = {"normal": 41137, "mutation": 41138}  # HX-CBD bookings in the mode

# Label register (Section 8.4.2): one label per Spark call; group ch08-<label>-<slug>.
LABELS = [
    ("I1", "define-reads", "define the two reads"),
    ("A1", "extract-checks", "extract checks (one aggregate collect)"),
    ("A2", "lookup-checks", "lookup checks (one collect)"),
    ("P1", "construct", "construct daily_load, clinic_refs, clinic_summary, candidates, joined"),
    ("P2", "explain", "clinic_summary.explain(mode=formatted)"),
    ("A3", "candidates-count", "candidates.count()"),
    ("A4", "joined-count", "joined.count()"),
    ("A5", "daily-load", "daily_load.collect()"),
    ("A6", "clinic-summary", "clinic_summary.collect()"),
]
GROUP = {lab: "ch08-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6")
A6_LOOKUP_GROUP = GROUP["A6"]

# Plan-check patterns (Q1-Q4) and recognition rules (a)-(d), Chapter 7 / Section 8.4.4.
PHYSICAL_HEADER = "== Physical Plan =="
DETAIL_HEADER_RE = re.compile(r"^\((\d+)\) (\S.*?)\s*$")
TREE_NUMBER_RE = re.compile(r"\((\d+)\)\s*$")
Q2_ARGS_RE = re.compile(r"^hashpartitioning\(facility_code#\d+, 4\)")
Q3_PARTITION_RE = re.compile(r"\[facility_code#\d+\]")

# UI-check rules (U1-U4, TE), Section 8.4.4. 10 s and 2 s are lab assumptions (RA-3).
UI_DEADLINE_S = 10.0
UI_REQUEST_CAP_S = 2.0
UI_POLL_S = 0.5
JOB_TERMINAL = ("SUCCEEDED", "FAILED")
STAGE_TERMINAL = ("COMPLETE", "SKIPPED", "FAILED")
JOB_INT_FIELDS = ("jobId",)
STAGE_INT_FIELDS = ("stageId", "attemptId", "numTasks", "numActiveTasks", "numCompleteTasks",
                    "numFailedTasks", "numKilledTasks", "shuffleReadRecords",
                    "shuffleWriteRecords", "inputRecords")
TASK_INT_FIELDS = ("taskId", "index", "attempt")
TASK_RECORDS_FIELD = "taskMetrics.shuffleReadMetrics.recordsRead"

CHECK_ORDER = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "J1", "V1", "V2", "V3", "V4",
               "E1", "E2", "M1", "Q1", "Q2", "Q3", "Q4", "U1", "U2", "U3", "U4", "X1", "X2", "X3"]
BUSINESS_IDS = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "J1", "V1", "V2", "V3", "V4",
                "E1", "E2"]
USAGE = "usage: healix_clinic_refs.py [--empty | --mutation] [--pause]"


# S2 Arguments -----------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause, seen = None, False, set()
    for arg in argv:
        if arg in seen:
            return None
        seen.add(arg)
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            pause = True
        else:
            return None
    return (mode or "normal", pause)


class Checks:
    def __init__(self):
        self.results = {}

    def put(self, cid, status, detail=""):
        self.results[cid] = (status, detail)

    def status(self, cid):
        return self.results.get(cid, ("SKIPPED", "not run"))[0]

    def line(self, cid):
        status, detail = self.results.get(cid, ("SKIPPED", "not run"))
        if status == "SKIPPED":
            return "CHECK %s SKIPPED (%s)" % (cid, detail)
        if status == "PASS":
            return "CHECK %s PASS" % cid + (" (%s)" % detail if detail else "")
        return "CHECK %s %s: %s" % (cid, status, detail)


def is_int(value):
    return type(value) is int


def nested(obj, dotted):
    cur = obj
    for part in dotted.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None, False
        cur = cur[part]
    return cur, True


# Plan recognition and Q1-Q4 ------------------------------------------------------
def split_plan(text):
    """Return (reason_or_None, tree_numbers, blocks) where blocks = [(n, name, lines)]."""
    if not text or not text.strip():
        return "empty", [], []
    lines = text.splitlines()
    if PHYSICAL_HEADER not in [ln.strip() for ln in lines]:
        return "b", [], []
    start = [ln.strip() for ln in lines].index(PHYSICAL_HEADER) + 1
    tree, i = [], start
    while i < len(lines) and lines[i].strip() != "":
        tree.append(lines[i])
        i += 1
    tree_numbers = [int(m.group(1)) for m in (TREE_NUMBER_RE.search(t) for t in tree) if m]
    blocks, current = [], None
    for ln in lines[i:]:
        m = DETAIL_HEADER_RE.match(ln)
        if m:
            current = (int(m.group(1)), m.group(2).strip(), [])
            blocks.append(current)
        elif current is not None:
            current[2].append(ln)
    if not tree_numbers:
        return "c", tree_numbers, blocks
    for n in tree_numbers:
        if sum(1 for b in blocks if b[0] == n) != 1:
            return "d", tree_numbers, blocks
    return None, tree_numbers, blocks


def block_arguments(block):
    for ln in block[2]:
        if ln.startswith("Arguments:"):
            return ln[len("Arguments:"):].strip()
    return ""


def plan_checks(text, checks):
    reason, _, blocks = split_plan(text)
    if reason == "empty":
        checks.put("Q1", "FAIL", "plan text empty")
    elif reason is not None:
        checks.put("Q1", "FAIL", "plan text not recognised: %s" % reason)
    else:
        checks.put("Q1", "PASS", "formatted plan recognised")
    if reason is not None:
        for cid in ("Q2", "Q3", "Q4"):
            checks.put(cid, "FAIL", "plan text empty" if reason == "empty" else "plan text not recognised")
        return
    exchanges = [b for b in blocks if b[1] == "Exchange"]
    if len(exchanges) != 1:
        checks.put("Q2", "FAIL", "exchange blocks=%d" % len(exchanges))
    else:
        args = block_arguments(exchanges[0])
        if Q2_ARGS_RE.match(args):
            checks.put("Q2", "PASS", args)
        else:
            checks.put("Q2", "FAIL", "exchange is not hashpartitioning(facility_code, 4): %s" % args)
    windows = [b for b in blocks if b[1] == "Window"]
    if len(windows) != 1:
        checks.put("Q3", "FAIL", "window blocks=%d" % len(windows))
    else:
        args = block_arguments(windows[0])
        if "row_number()" in args and Q3_PARTITION_RE.search(args):
            checks.put("Q3", "PASS", "row_number() partitioned by [facility_code#<n>]")
        else:
            checks.put("Q3", "FAIL", "window not partitioned by facility_code: %s" % args)
    if "AdaptiveSparkPlan" in text:
        checks.put("Q4", "FAIL", "AdaptiveSparkPlan present")
    else:
        checks.put("Q4", "PASS", "no AdaptiveSparkPlan")


# REST access with one monotonic deadline (BR-8a) -----------------------------------
class Rest:
    def __init__(self, base, deadline):
        self.base = base
        self.deadline = deadline
        self.urls = []
        self.last_error = None

    def remaining(self):
        return self.deadline - time.monotonic()

    def get(self, path):
        """Return (text, error). No request starts after the deadline."""
        remaining = self.remaining()
        if remaining <= 0:
            return None, "deadline passed"
        timeout = min(UI_REQUEST_CAP_S, remaining)
        url = self.base + path
        if url not in self.urls:
            self.urls.append(url)
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:
                chunks = []
                while True:
                    if time.monotonic() >= self.deadline:
                        self.last_error = "body abandoned at deadline"
                        return None, self.last_error
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
            return b"".join(chunks).decode("utf-8", errors="replace"), None
        except urllib.error.URLError as exc:
            self.last_error = str(getattr(exc, "reason", exc))
        except Exception as exc:  # timeouts, resets: recorded as the last error
            self.last_error = str(exc) or exc.__class__.__name__
        return None, self.last_error


def parse_json(text):
    try:
        return json.loads(text), True
    except (TypeError, ValueError):
        return None, False


def validate_jobs(doc):
    if not isinstance(doc, list):
        return "not a JSON list"
    for job in doc:
        if not isinstance(job, dict):
            return "entry not an object"
        if not is_int(job.get("jobId")):
            return "jobId"
        if not isinstance(job.get("status"), str):
            return "status"
        ids = job.get("stageIds")
        if not isinstance(ids, list) or not all(is_int(s) for s in ids):
            return "stageIds"
        if "jobGroup" in job and job["jobGroup"] is not None and not isinstance(job["jobGroup"], str):
            return "jobGroup"
    return None


def validate_stage(doc, sid):
    if not isinstance(doc, list):
        return "not a JSON list"
    for att in doc:
        if not isinstance(att, dict):
            return "entry not an object"
        for field in STAGE_INT_FIELDS:
            if not is_int(att.get(field)):
                return field
        if att["stageId"] != sid:
            return "stageId"
        if not isinstance(att.get("status"), str):
            return "status"
    return None


def stage_settled(attempts):
    if not attempts:
        return False
    for att in attempts:
        if att["status"] not in STAGE_TERMINAL:
            return False
        if att["status"] == "COMPLETE" and att["numActiveTasks"] != 0:
            return False
    return True


def task_evidence(text, err, attempt, rest):
    """BR-8c: return (complete, reason, tasks)."""
    n = attempt["numTasks"]
    if text is None:
        if err == "deadline passed":
            return False, "ui data not complete after 10 s", None
        return False, "task list not reachable: %s" % err, None
    doc, ok = parse_json(text)
    if not ok:
        return False, "task list not parseable", None
    if not isinstance(doc, list):
        return False, "task list not a JSON list", None
    for k, entry in enumerate(doc):
        if not isinstance(entry, dict):
            return False, "task entry %d missing or not integer: taskId" % k, None
        for field in TASK_INT_FIELDS:
            if not is_int(entry.get(field)):
                return False, "task entry %d missing or not integer: %s" % (k, field), None
        if not isinstance(entry.get("status"), str):
            return False, "task entry %d missing or not string: status" % k, None
        value, present = nested(entry, TASK_RECORDS_FIELD)
        if not present or not is_int(value):
            return False, "task entry %d missing or not integer: %s" % (k, TASK_RECORDS_FIELD), None
    seen_ids = set()
    for entry in doc:
        if entry["taskId"] in seen_ids:
            return False, "duplicate task id %d" % entry["taskId"], None
        seen_ids.add(entry["taskId"])
    counts = {}
    for entry in doc:
        counts[entry["index"]] = counts.get(entry["index"], 0) + 1
    for idx in sorted(counts):
        if counts[idx] != 1:
            return False, "task index %d listed %d times" % (idx, counts[idx]), None
    if len(doc) != n:
        return False, "tasks listed=%d numTasks=%d" % (len(doc), n), None
    if sorted(counts) != list(range(n)):
        return False, "task indices not 0..%d" % (n - 1), None
    for entry in sorted(doc, key=lambda e: e["index"]):
        if entry["status"] != "SUCCESS":
            return False, "task not successful: index %d status %s" % (entry["index"], entry["status"]), None
    c, f, k = attempt["numCompleteTasks"], attempt["numFailedTasks"], attempt["numKilledTasks"]
    if c != n or f != 0 or k != 0:
        return False, "stage counters: complete=%d failed=%d killed=%d of %d" % (c, f, k, n), None
    total = sum(nested(e, TASK_RECORDS_FIELD)[0] for e in doc)
    if total != attempt["shuffleReadRecords"]:
        return False, "task records sum %d \u2260 stage %d" % (total, attempt["shuffleReadRecords"]), None
    return True, None, doc


def ui_evidence(sc, ui_url, app_id, mode, checks):
    """S11: REST reads on the driver; evaluates U1-U4. No Spark job is started."""
    started = time.monotonic()
    deadline = started + UI_DEADLINE_S
    if ui_url is None:
        checks.put("U1", "FAIL", "ui disabled")
        for cid in ("U2", "U3", "U4"):
            checks.put(cid, "FAIL", "no ui evidence")
        return
    rest_base = ui_url + "/api/v1/applications/" + app_id
    rest = Rest(rest_base, deadline)
    jobs_state = ("unreachable", "no response")   # last observed state of the jobs read
    ever_parsed = False
    a6_jobs = []
    stage_ids = []
    stages = {}
    stage_problem = None   # definitive U2 failure from a stage response
    settled = False
    while True:
        text, err = rest.get("/jobs")
        if text is None:
            jobs_state = ("unreachable", err)
        else:
            doc, ok = parse_json(text)
            if not ok:
                jobs_state = ("unparseable", None)
            else:
                ever_parsed = True
                problem = validate_jobs(doc)
                if problem:
                    jobs_state = ("malformed", problem)
                else:
                    a6_jobs = sorted((j for j in doc if j.get("jobGroup") == A6_LOOKUP_GROUP),
                                     key=lambda j: j["jobId"])
                    if not a6_jobs:
                        jobs_state = ("nogroup", None)
                    elif not all(j["status"] in JOB_TERMINAL for j in a6_jobs):
                        jobs_state = ("unsettled", None)
                    else:
                        jobs_state = ("settled", None)
        if jobs_state[0] == "settled":
            stage_ids = sorted(set(s for j in a6_jobs for s in j["stageIds"]))
            all_settled = True
            for sid in stage_ids:
                s_text, s_err = rest.get("/stages/%d" % sid)
                if s_text is None:
                    all_settled = False
                    break
                s_doc, s_ok = parse_json(s_text)
                if not s_ok:
                    stage_problem = "stage response not parseable: %d" % sid
                    break
                bad_field = validate_stage(s_doc, sid)
                if bad_field:
                    stage_problem = "stage response malformed: %d %s" % (sid, bad_field)
                    break
                stages[sid] = s_doc
                if not stage_settled(s_doc):
                    all_settled = False
            if stage_problem or all_settled:
                settled = stage_problem is None
                break
        remaining = rest.remaining()
        if remaining <= 0:
            break
        time.sleep(min(UI_POLL_S, remaining))
        if rest.remaining() <= 0:
            break

    elapsed = time.monotonic() - started
    timed_out = not settled and stage_problem is None
    if timed_out:
        jobs_txt = ", ".join("%d:%s" % (j["jobId"], j["status"]) for j in a6_jobs) or "none"
        att_txt = ", ".join("%d.%d:%s tasks %d/%d" % (a["stageId"], a["attemptId"], a["status"],
                                                      a["numCompleteTasks"], a["numTasks"])
                            for sid in sorted(stages) for a in stages[sid]) or "none"
        print("UI WAIT TIMEOUT after %.1f s \u2014 last observed: jobs %s; stage attempts %s; last error: %s"
              % (elapsed, jobs_txt, att_txt, rest.last_error or "none"))
    else:
        print("UI evidence settled after %.1f s (recorded only, never asserted)" % elapsed)

    # U1 job evidence
    u1_fail = None
    kind = jobs_state[0]
    if kind != "settled":
        if not ever_parsed and kind == "unreachable":
            u1_fail = "rest not reachable: %s" % jobs_state[1]
        elif not ever_parsed:
            u1_fail = "rest response not parseable"
        elif kind == "malformed":
            u1_fail = "jobs response malformed: %s" % jobs_state[1]
        elif kind == "nogroup":
            u1_fail = "no job with group %s" % A6_LOOKUP_GROUP
        else:
            u1_fail = "ui data not complete after 10 s"
    else:
        for j in a6_jobs:
            if j["status"] != "SUCCEEDED":
                u1_fail = "job not succeeded: %d %s" % (j["jobId"], j["status"])
                break
    if u1_fail:
        checks.put("U1", "FAIL", u1_fail)
        for cid in ("U2", "U3", "U4"):
            checks.put(cid, "FAIL", "no ui evidence")
        print_urls(rest)
        return
    checks.put("U1", "PASS", "A6 jobs %s all SUCCEEDED" % ",".join(str(j["jobId"]) for j in a6_jobs))

    # Stage table (every stage of A6's jobs)
    print("stage table (A6 jobs %s):" % ",".join(str(j["jobId"]) for j in a6_jobs))
    print("%-8s %-8s %-9s %6s %20s %21s %14s" % ("stage", "attempt", "status", "tasks",
                                                 "shuffle_read_records", "shuffle_write_records",
                                                 "input_records"))
    for sid in sorted(stages):
        for a in stages[sid]:
            print("%-8d %-8d %-9s %6d %20d %21d %14d" % (a["stageId"], a["attemptId"], a["status"],
                                                         a["numTasks"], a["shuffleReadRecords"],
                                                         a["shuffleWriteRecords"], a["inputRecords"]))

    # U2 window stage attempt identified
    u2_fail = None
    window = None
    if stage_problem:
        u2_fail = stage_problem
    elif not settled:
        u2_fail = "ui data not complete after 10 s"
    else:
        for sid in stage_ids:
            atts = stages[sid]
            if len(atts) != 1 or any(a["status"] == "FAILED" for a in atts):
                u2_fail = "stage retried or failed: %d attempts=%s" % (
                    sid, ",".join("%d:%s" % (a["attemptId"], a["status"]) for a in atts))
                break
        if u2_fail is None:
            shuffle_read = [a for sid in stage_ids for a in stages[sid]
                            if a["status"] == "COMPLETE" and a["shuffleReadRecords"] > 0]
            if not shuffle_read:
                u2_fail = "no shuffle-read stage"
            elif len(shuffle_read) > 1:
                u2_fail = "shuffle-read stages=%d" % len(shuffle_read)
            elif shuffle_read[0]["shuffleReadRecords"] != EXPECTED_SHUFFLE_RECORDS:
                u2_fail = "shuffle records=%d expected %d" % (shuffle_read[0]["shuffleReadRecords"],
                                                               EXPECTED_SHUFFLE_RECORDS)
            else:
                window = shuffle_read[0]
    if u2_fail:
        checks.put("U2", "FAIL", u2_fail)
        for cid in ("U3", "U4"):
            checks.put(cid, "FAIL", "window stage not identified")
        print_urls(rest)
        return
    checks.put("U2", "PASS", "window stage attempt %d.%d shuffleReadRecords=%d"
               % (window["stageId"], window["attemptId"], window["shuffleReadRecords"]))

    # TE task evidence (prerequisite of U3 and U4; not a check)
    sid, aid, n_tasks = window["stageId"], window["attemptId"], window["numTasks"]
    task_path = "/stages/%d/%d/taskList?offset=0&length=%d" % (sid, aid, n_tasks + 1)
    t_text, t_err = rest.get(task_path)
    complete, reason, tasks = task_evidence(t_text, t_err, window, rest)
    if not complete:
        print("TASK EVIDENCE: INCOMPLETE: %s" % reason)
        for cid in ("U3", "U4"):
            checks.put(cid, "FAIL", "task evidence incomplete: %s" % reason)
        print_urls(rest)
        return
    total = sum(nested(t, TASK_RECORDS_FIELD)[0] for t in tasks)
    print("TASK EVIDENCE %d.%d: COMPLETE tasks=%d records=%d" % (sid, aid, len(tasks), total))
    ordered = sorted(tasks, key=lambda t: (-nested(t, TASK_RECORDS_FIELD)[0], t["index"]))
    print("task table (window stage %d.%d, sorted by shuffle read records):" % (sid, aid))
    print("%-6s %-8s %-8s %-8s %20s %12s" % ("index", "task_id", "attempt", "status",
                                             "shuffle_read_records", "duration_ms"))
    for t in ordered:
        dur = t.get("duration")
        print("%-6d %-8d %-8d %-8s %20d %12s" % (t["index"], t["taskId"], t["attempt"], t["status"],
                                                 nested(t, TASK_RECORDS_FIELD)[0],
                                                 dur if is_int(dur) else "n/a"))

    # U3 correct partition count
    if n_tasks == EXPECTED_WINDOW_TASKS:
        checks.put("U3", "PASS", "tasks=%d" % n_tasks)
    else:
        checks.put("U3", "FAIL", "tasks=%d expected %d" % (n_tasks, EXPECTED_WINDOW_TASKS))

    # U4 skew on complete evidence of any length (does not depend on U3)
    busiest = ordered[0]
    m = nested(busiest, TASK_RECORDS_FIELD)[0]
    pct = (100.0 * m / total) if total else 0.0
    print("skew: max_task_records=%d of %d (%.2f%%)" % (m, total, pct))
    durations = sorted(t["duration"] for t in tasks if is_int(t.get("duration")))
    if durations:
        mid = len(durations) // 2
        median = durations[mid] if len(durations) % 2 else (durations[mid - 1] + durations[mid]) / 2.0
    else:
        median = "n/a"
    print("recorded only: busiest task index=%d duration_ms=%s; median task duration_ms=%s"
          % (busiest["index"], busiest.get("duration", "n/a"), median))
    threshold = U4_THRESHOLD[mode]
    if m >= threshold:
        checks.put("U4", "PASS", "max task records=%d >= %d" % (m, threshold))
    else:
        checks.put("U4", "FAIL", "max task records=%d < %d" % (m, threshold))
    print_urls(rest)


def print_urls(rest):
    print("REST requests (distinct URLs, in first-request order):")
    for url in rest.urls:
        print("REST url %s" % url)


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    print("mode: %s" % mode)

    import pyspark
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    # S3 Schemas ------------------------------------------------------------------
    extract_schema = StructType([
        StructField("appointment_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("facility_code", StringType(), True),
        StructField("scheduled_start_utc", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("extracted_at_utc", TimestampType(), True),
    ])
    lookup_schema = StructType([
        StructField("facility_code", StringType(), True),
        StructField("facility_name", StringType(), True),
        StructField("timezone", StringType(), True),
    ])

    # S4 Session and settings -----------------------------------------------------
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    checks = Checks()
    code = 1
    try:
        sc = spark.sparkContext
        ui_url = sc.uiWebUrl
        app_id = sc.applicationId
        settings = {
            "pyspark": pyspark.__version__,
            "spark.version": spark.version,
            "spark.master": sc.master,
            "spark.sql.session.timeZone": spark.conf.get("spark.sql.session.timeZone"),
            "defaultParallelism": sc.defaultParallelism,
            "spark.sql.adaptive.enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "spark.sql.shuffle.partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "spark.sql.autoBroadcastJoinThreshold": spark.conf.get("spark.sql.autoBroadcastJoinThreshold"),
            "applicationId": app_id,
            "uiWebUrl": ui_url,
        }
        for key, value in settings.items():
            print("setting %s = %s" % (key, value))
        v0_bad = []
        if settings["pyspark"] != "4.1.1" or settings["spark.version"] != "4.1.1":
            v0_bad.append("version %s/%s" % (settings["pyspark"], settings["spark.version"]))
        if settings["spark.master"] != "local[2]":
            v0_bad.append("master %s" % settings["spark.master"])
        if settings["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("timeZone %s" % settings["spark.sql.session.timeZone"])
        if str(settings["spark.sql.adaptive.enabled"]).lower() != "false":
            v0_bad.append("spark.sql.adaptive.enabled=%s" % settings["spark.sql.adaptive.enabled"])
        if str(settings["spark.sql.shuffle.partitions"]) != "4":
            v0_bad.append("spark.sql.shuffle.partitions=%s" % settings["spark.sql.shuffle.partitions"])
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, AQE false, shuffle partitions 4")

        def reader(schema):
            return (spark.read.schema(schema)
                    .option("header", "true")
                    .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
                    .option("timeZone", "UTC")
                    .option("mode", "PERMISSIVE")
                    .option("enableDateTimeParsingFallback", "false")
                    .option("nullValue", "NULL")
                    .option("emptyValue", "")
                    .option("quote", '"')
                    .option("ignoreLeadingWhiteSpace", "false")
                    .option("ignoreTrailingWhiteSpace", "false"))

        # S5 I1 define reads ------------------------------------------------------
        sc.setJobGroup(GROUP["I1"], DESC["I1"])
        extract = reader(extract_schema).csv(INPUTS[mode])
        lookup = reader(lookup_schema).csv(LOOKUP_PATH)

        facility_key = F.when(F.trim(F.col("facility_code")) == "", F.lit(None)).otherwise(
            F.trim(F.col("facility_code")))

        # S6 A1, A2 read checks -----------------------------------------------------
        sc.setJobGroup(GROUP["A1"], DESC["A1"])
        a1 = extract.agg(
            F.count(F.lit(1)).alias("rows"),
            F.coalesce(F.sum(F.when(F.col("appointment_id").isNull(), 1).otherwise(0)), F.lit(0)).alias("null_id"),
            F.countDistinct("appointment_id").alias("distinct_id"),
            F.coalesce(F.sum(F.when(F.col("scheduled_start_utc").isNull(), 1).otherwise(0)), F.lit(0)).alias("null_start"),
            F.coalesce(F.sum(F.when(F.col("status").isNull() | ~F.col("status").isin(*STATUSES), 1).otherwise(0)), F.lit(0)).alias("bad_status"),
            F.coalesce(F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)), F.lit(0)).alias("cancelled"),
            F.coalesce(F.sum(F.when((F.col("status") != "cancelled") & facility_key.isNull(), 1).otherwise(0)), F.lit(0)).alias("missing_facility"),
        ).collect()[0]
        sc.setJobGroup(GROUP["A2"], DESC["A2"])
        a2 = lookup.agg(
            F.count(F.lit(1)).alias("rows"),
            F.coalesce(F.sum(F.when(F.col("facility_code").isNull(), 1).otherwise(0)), F.lit(0)).alias("null_code"),
            F.countDistinct("facility_code").alias("distinct_code"),
            F.coalesce(F.sum(F.when(F.col("timezone").isNull() | (F.col("timezone") != EXPECTED_TZ), 1).otherwise(0)), F.lit(0)).alias("bad_tz"),
        ).collect()[0]
        n_rows, n_cancelled, n_missing = a1["rows"], a1["cancelled"], a1["missing_facility"]
        checks.put("R1", "PASS" if a1["null_id"] == 0 else "FAIL", "null appointment_id=%d" % a1["null_id"])
        nonnull = n_rows - a1["null_id"]
        checks.put("R2", "PASS" if a1["distinct_id"] == nonnull else "FAIL",
                   "distinct appointment_id=%d of %d" % (a1["distinct_id"], nonnull))
        checks.put("R3", "PASS" if a1["null_start"] == 0 else "FAIL",
                   "null scheduled_start_utc=%d" % a1["null_start"])
        checks.put("R4", "PASS" if a1["bad_status"] == 0 else "FAIL",
                   "out-of-vocabulary status=%d" % a1["bad_status"])
        checks.put("F1", "PASS" if a2["null_code"] == 0 else "FAIL", "null facility_code=%d" % a2["null_code"])
        checks.put("F2", "PASS" if a2["distinct_code"] == a2["rows"] - a2["null_code"] else "FAIL",
                   "distinct facility_code=%d of %d" % (a2["distinct_code"], a2["rows"] - a2["null_code"]))
        checks.put("F3", "PASS" if a2["bad_tz"] == 0 else "FAIL", "timezone not %s=%d" % (EXPECTED_TZ, a2["bad_tz"]))

        stopped = None
        if any(checks.status(c) == "FAIL" for c in ("R1", "R2", "R3", "R4", "F1", "F2", "F3")):
            stopped = "stopped after read checks"
        ran = {"I1", "A1", "A2"}
        plan_text = ""
        joined_n = candidates_n = None
        daily_rows, summary_rows = [], []

        if stopped is None:
            # S7 P1 construct (definitions only; no action, no ordering, no .rdd) ---------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            keyed = extract.withColumn("facility_key", facility_key).drop("facility_code")
            bookings_in = keyed.where((F.col("status") != "cancelled") & F.col("facility_key").isNotNull())
            joined = (
                bookings_in.join(lookup, bookings_in["facility_key"] == lookup["facility_code"], "inner")
                .withColumn("report_date_facility_local",
                            F.to_date(F.from_utc_timestamp(F.col("scheduled_start_utc"), F.col("timezone"))))
            )
            daily_load = joined.groupBy("report_date_facility_local", "facility_code").agg(
                F.count(F.lit(1)).alias("bookings"))
            window_spec = Window.partitionBy("facility_code").orderBy("scheduled_start_utc", "appointment_id")
            clinic_refs = joined.repartition(1).withColumn("clinic_seq", F.row_number().over(window_spec))
            clinic_summary = clinic_refs.groupBy("facility_code").agg(
                F.count(F.lit(1)).alias("bookings"),
                F.max(F.when(F.col("clinic_seq") == 1, F.col("appointment_id"))).alias("first_ref"),
                F.max_by("appointment_id", "clinic_seq").alias("last_ref"),
                F.max("clinic_seq").alias("max_clinic_seq"),
            )
            candidates = bookings_in
            ran.add("P1")

            # S8 P2 explain and capture ------------------------------------------------
            sc.setJobGroup(GROUP["P2"], DESC["P2"])
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                clinic_summary.explain(mode="formatted")
            plan_text = buf.getvalue()
            ran.add("P2")
            print("P2 formatted plan (captured):")
            print(plan_text, end="" if plan_text.endswith("\n") else "\n")
            plan_checks(plan_text, checks)

            # S9 labelled actions --------------------------------------------------------
            sc.setJobGroup(GROUP["A3"], DESC["A3"])
            candidates_n = candidates.count()
            ran.add("A3")
            sc.setJobGroup(GROUP["A4"], DESC["A4"])
            joined_n = joined.count()
            ran.add("A4")
            if joined_n == candidates_n:
                checks.put("J1", "PASS", "joined=%d candidates=%d" % (joined_n, candidates_n))
            else:
                checks.put("J1", "FAIL", "joined=%d candidates=%d" % (joined_n, candidates_n))
                stopped = "stopped after J1"
            if stopped is None:
                sc.setJobGroup(GROUP["A5"], DESC["A5"])
                daily_rows = sorted((r["report_date_facility_local"].isoformat(), r["facility_code"],
                                     int(r["bookings"])) for r in daily_load.collect())
                ran.add("A5")
                sc.setJobGroup(GROUP["A6"], DESC["A6"])
                summary_rows = sorted((r["facility_code"], int(r["bookings"]), r["first_ref"], r["last_ref"],
                                       int(r["max_clinic_seq"])) for r in clinic_summary.collect())
                ran.add("A6")
                print("daily load (A5), %d rows, sum bookings=%d:" % (len(daily_rows),
                                                                      sum(r[2] for r in daily_rows)))
                print(fmt_table(("report_date_facility_local", "facility_code", "bookings"), daily_rows))
                print("clinic summary (A6), %d rows:" % len(summary_rows))
                print(fmt_table(("facility_code", "bookings", "first_ref", "last_ref", "max_clinic_seq"),
                                summary_rows))

        bookings_measured = joined_n if joined_n is not None else 0
        print("input=%d bookings=%d cancelled=%d missing_facility=%d"
              % (n_rows, bookings_measured, n_cancelled, n_missing))

        # Business checks V1-V4, E1-E2, M1 -------------------------------------------
        if stopped is None:
            if mode == "normal":
                checks.put("V1", "PASS" if daily_rows == EXPECTED_DAILY else "FAIL",
                           "%d rows, sum %d" % (len(daily_rows), sum(r[2] for r in daily_rows)))
                checks.put("V2", "PASS" if summary_rows == EXPECTED_SUMMARY else "FAIL",
                           "; ".join("%s %d %s %s %d" % r for r in summary_rows))
            else:
                for cid in ("V1", "V2"):
                    checks.put(cid, "SKIPPED", "%s mode" % mode)
            recon = "%d = %d + %d + %d" % (n_rows, joined_n, n_cancelled, n_missing)
            if mode in ("normal", "mutation"):
                ok = (n_rows, joined_n, n_cancelled, n_missing) == EXPECTED_TOTALS and \
                    n_rows == joined_n + n_cancelled + n_missing
                checks.put("V3", "PASS" if ok else "FAIL", recon)
            else:
                checks.put("V3", "SKIPPED", "empty mode")
            sum_daily = sum(r[2] for r in daily_rows)
            sum_summary = sum(r[1] for r in summary_rows)
            seq_ok = all(r[4] == r[1] for r in summary_rows)
            v4_ok = sum_daily == sum_summary == joined_n and seq_ok
            checks.put("V4", "PASS" if v4_ok else "FAIL",
                       "sum daily=%d sum clinic=%d joined=%d max_clinic_seq=bookings %s"
                       % (sum_daily, sum_summary, joined_n, "yes" if seq_ok else "no"))
            if mode == "empty":
                checks.put("E1", "PASS" if not daily_rows and not summary_rows else "FAIL",
                           "daily rows=%d clinic rows=%d" % (len(daily_rows), len(summary_rows)))
                e2_ok = n_rows == 0 and joined_n == 0 and n_cancelled == 0 and n_missing == 0
                checks.put("E2", "PASS" if e2_ok else "FAIL", recon)
            else:
                for cid in ("E1", "E2"):
                    checks.put(cid, "SKIPPED", "%s mode" % mode)
            if mode == "mutation":
                m_ok = daily_rows == MUTATION_DAILY and summary_rows == MUTATION_SUMMARY
                checks.put("M1", "PASS" if m_ok else "FAIL",
                           "; ".join("%s %d %s %s %d" % r for r in summary_rows))
            else:
                checks.put("M1", "SKIPPED", "%s mode" % mode)
        else:
            later = ["J1"] if stopped == "stopped after read checks" else []
            for cid in later + ["V1", "V2", "V3", "V4", "E1", "E2", "M1"]:
                checks.put(cid, "SKIPPED", stopped)
        if stopped == "stopped after read checks":
            for cid in ("Q1", "Q2", "Q3", "Q4"):
                checks.put(cid, "SKIPPED", stopped)

        # S10 census (status tracker; no new Spark work) -------------------------------
        tracker = sc.statusTracker()
        census = {}
        for lab, _, _ in LABELS:
            ids = sorted(tracker.getJobIdsForGroup(GROUP[lab]))
            infos = []
            for jid in ids:
                info = tracker.getJobInfo(jid)
                infos.append((jid, info.status if info is not None else "UNKNOWN"))
            census[lab] = infos
        no_group = sorted(tracker.getJobIdsForGroup(None))
        no_group_infos = []
        for jid in no_group:
            info = tracker.getJobInfo(jid)
            no_group_infos.append((jid, info.status if info is not None else "UNKNOWN"))
        rows = []
        for lab, _, _ in LABELS:
            infos = census[lab]
            if lab not in ran:
                outcome = "not run"
            elif lab in ("P1", "P2"):
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab == "I1":
                outcome = "recorded"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab, len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # S11 UI evidence -----------------------------------------------------------------
        if stopped is not None:
            for cid in ("U1", "U2", "U3", "U4"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "empty":
            for cid in ("U1", "U2", "U3", "U4"):
                checks.put(cid, "SKIPPED", "empty mode")
        else:
            ui_evidence(sc, ui_url, app_id, mode, checks)

        # X1-X3 execution observations (Chapter 5 semantics) ---------------------------------
        if stopped == "stopped after read checks":
            for cid in ("X1", "X2", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "mutation":
            for cid in ("X1", "X2", "X3"):
                checks.put(cid, "SKIPPED", "mutation mode")
        else:
            for cid, lab, name in (("X1", "P1", "plan_jobs"), ("X2", "P2", "explain_jobs")):
                infos = census[lab]
                if infos:
                    checks.put(cid, "FAIL", "%s=%d (%s: jobs %s)" % (name, len(infos), DESC[lab],
                                                                    ",".join(str(j) for j, _ in infos)))
                else:
                    checks.put(cid, "INCONCLUSIVE",
                               "%s=0; no job recorded is not proof of zero jobs" % name)
            if mode == "normal":
                seen, dup, bad, silent = {}, [], [], []
                for lab, _, _ in LABELS:
                    for jid, status in census[lab]:
                        if jid in seen:
                            dup.append(jid)
                        seen[jid] = lab
                for lab in ACTION_LABELS:
                    if lab not in ran:
                        continue
                    if not census[lab]:
                        silent.append(lab)
                    for jid, status in census[lab]:
                        if status != "SUCCEEDED":
                            bad.append("%d:%s" % (jid, status))
                if bad or dup or no_group_infos:
                    checks.put("X3", "FAIL", "not succeeded=%s duplicate ids=%s no-group jobs=%s"
                               % (bad or "-", dup or "-", [j for j, _ in no_group_infos] or "-"))
                elif silent:
                    checks.put("X3", "INCONCLUSIVE", "no job recorded for %s" % ", ".join(silent))
                else:
                    checks.put("X3", "PASS", "every action label OBSERVED, all SUCCEEDED, no no-group job")
            else:
                checks.put("X3", "SKIPPED", "%s mode" % mode)

        # S12 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            business_required = [c for c in BUSINESS_IDS if checks.status(c) != "SKIPPED"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business_required):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("Q1", "Q2", "Q3", "Q4")):
                print("PLAN OK")
            if mode != "empty" and all(checks.status(c) == "PASS" for c in ("U1", "U2", "U3", "U4")):
                print("UI OK")
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif mode == "mutation":
            print("MUTATION OK")
            code = 0
        else:
            print("VERIFY OK (%s)" % mode)
            code = 0
        sys.stdout.flush()
        if pause:
            print("UI open at %s \u2014 press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
    finally:
        spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
