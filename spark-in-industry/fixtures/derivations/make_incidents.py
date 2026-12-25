"""Write the fixture files of b2-ch28 (framework), b2-ch29 (F1-F4) and b2-ch30 (F5-F10). Deterministic: no random numbers, no clock.

    python3 make_incidents.py <fixtures folder>

The practice week comes from inputs/ch34. The incident records are designed for teaching: they were not recorded on a platform.
"""
import csv
import io
import json
import os
import sys

FX = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from incident_base import practice_week  # noqa: E402


def save(path, text):
    full = os.path.join(FX, path)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8", newline="") as handle:
        handle.write(text)


def save_json(path, value):
    save(path, json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def save_csv(path, header, rows):
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header.split(","))
    writer.writerows(rows)
    save(path, out.getvalue())


def save_lines(path, records):
    save(path, "".join(json.dumps(r) + "\n" for r in records))


# ---------- Chapter 28: the framework ----------
QUESTIONS = ["What happened?", "How was it detected?", "What was the root cause?", "What was the business impact?",
             "How was the affected data recovered?", "What evidence confirms successful recovery?",
             "What controls will prevent recurrence?"]
STAGES = [("detection_and_evidence", "Detection and evidence collection"), ("triage_and_containment", "Triage and containment"),
          ("root_cause_analysis", "Root cause analysis"), ("controlled_recovery", "Controlled technical recovery"),
          ("reconciliation_and_validation", "Data reconciliation and validation"),
          ("prevention_and_negative_testing", "Preventive engineering and negative testing"),
          ("post_incident_report", "Post-incident report")]
CRITERIA = [("Baseline", "A known-good state is established before the failure is injected."),
            ("Failure injection", "Reproducible code creates the incident."),
            ("Failure evidence", "The injected fault is shown to cause an error or a wrong state."),
            ("Diagnosis", "The evidence is enough to find the root cause without help."),
            ("Recovery", "A technically correct recovery procedure is carried out."),
            ("Data reconciliation", "Recovered results are compared with independently established expected results."),
            ("Idempotency", "The recovery or the corrected step is repeated and changes nothing, where that applies."),
            ("Prevention", "A preventive control is implemented and tested."),
            ("Negative testing", "The control is shown to detect or block the original failure."),
            ("Isolation", "Nothing outside the exercise is changed."),
            ("Reproducibility", "The exercise runs in a fresh environment without manual repair of the code."),
            ("Post-incident report", "The findings and the recovery evidence are written down.")]
save_json("b2-ch28/post-incident-report-template.json", {"incident": "", "severity": "", "questions": [
    {"number": n, "question": q, "answer": "", "evidence_files": []} for n, q in enumerate(QUESTIONS, 1)]})
save_json("b2-ch28/incident-lifecycle.json", {"stages": [
    {"order": n, "id": i, "name": name} for n, (i, name) in enumerate(STAGES, 1)]})
save_json("b2-ch28/acceptance-criteria.json", {"criteria": [
    {"number": n, "criterion": c, "requirement": r} for n, (c, r) in enumerate(CRITERIA, 1)]})

# ---------- F1 ----------
CONTRACT = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence", "extracted_at_utc"]
TYPES = {"scheduled_start_utc": "timestamp", "source_sequence": "bigint", "extracted_at_utc": "timestamp"}
save_json("b2-ch29/F1/data-contract.json", {
    "contract": "healix.appointments.nightly", "version": "1.0", "owner": "Booking system team",
    "columns": [{"name": c, "type": TYPES.get(c, "string"), "required": True} for c in CONTRACT],
    "change_policy": {"new optional column": "compatible: ignore it, record it, review the contract",
                      "missing or renamed required column": "breaking: do not publish; a reviewed mapping is needed",
                      "changed type of a required column": "breaking: do not publish; a reviewed mapping is needed",
                      "row that cannot be mapped": "quarantine the row, report it to the owner, and count it"}})
with open(os.path.join(FX, "inputs/ch34/extract-2026-03-31.csv"), encoding="utf-8", newline="") as handle:
    night = [line.split(",") for line in handle.read().splitlines()][1:]
first, second = night[:17], night[17:]
HELD = {"A34-0040", "A34-0043"}
save_csv("b2-ch29/F1/delivered/part-1.csv", ",".join(CONTRACT), first)
save_csv("b2-ch29/F1/delivered/part-2.csv",
         "appointment_id,patient_id,facility_code,scheduled_start_utc,appointment_status,source_sequence,extracted_at_utc,booking_channel",
         [r[:5] + ["SEQ-PENDING" if r[0] in HELD else "SEQ-" + r[5], r[6], ["web", "phone", "front_desk"][k % 3]]
          for k, r in enumerate(second)])
save_csv("b2-ch29/F1/source-resend.csv", "appointment_id,source_sequence", [[r[0], r[5]] for r in second if r[0] in HELD])
save_csv("b2-ch29/F1/load-log.csv", "time_utc,run_id,level,message", [
    ["2026-03-31T14:05:00Z", "load-0331", "INFO", "start: extract for 2026-03-31 delivered in 2 parts"],
    ["2026-03-31T14:05:20Z", "load-0331", "INFO", "part-1.csv: 17 lines appended to bronze.appointments"],
    ["2026-03-31T14:05:41Z", "load-0331", "ERROR", "part-2.csv: column 'status' cannot be resolved"],
    ["2026-03-31T14:05:42Z", "load-0331", "ERROR", "run failed; no rollback step is defined"]])

# ---------- F2 ----------
save_csv("b2-ch29/F2/table-before.csv", "appointment_id,facility_code,status,last_seq,is_deleted", [
    ["A12-001", "HX-BLK", "booked", 201, "false"], ["A12-002", "HX-CBD", "booked", 188, "false"],
    ["A12-003", "HX-PAR", "booked", 190, "false"], ["A12-004", "HX-BNE", "booked", 195, "false"],
    ["A12-005", "HX-BNE", "booked", 196, "false"], ["A12-006", "HX-CBD", "attended", 230, "false"]])
CDC = [("C-9001", "A12-002", "HX-CBD", "rescheduled", "U", 202), ("C-9002", "A12-002", "HX-CBD", "attended", "U", 215),
       ("C-9003", "A12-013", "HX-BLK", "booked", "I", 203), ("C-9001", "A12-002", "HX-CBD", "rescheduled", "U", 202),
       ("C-9005", "A12-005", "HX-BNE", "cancelled", "U", 219), ("C-9004", "A12-005", "HX-BNE", "rescheduled", "U", 206),
       ("C-9007", "A12-003", "HX-PAR", "", "D", 221), ("C-9006", "A12-003", "HX-PAR", "attended", "U", 210),
       ("C-9008", "A12-006", "HX-CBD", "booked", "U", 212), ("C-9009", "A12-013", "HX-BLK", "attended", "U", 224),
       ("C-9002", "A12-002", "HX-CBD", "attended", "U", 215), ("C-9010", "A12-014", "HX-PAR", "booked", "I", 226),
       ("C-9003", "A12-013", "HX-BLK", "booked", "I", 203)]
save_csv("b2-ch29/F2/cdc-batch.csv", "arrival,event_id,appointment_id,facility_code,status,op,source_seq",
         [(n,) + r for n, r in enumerate(CDC, 1)])
save_csv("b2-ch29/F2/contradiction.csv", "arrival,event_id,appointment_id,facility_code,status,op,source_seq",
         [(1, "C-9101", "A12-001", "HX-BLK", "attended", "U", 240), (2, "C-9102", "A12-001", "HX-BLK", "cancelled", "U", 240)])

# ---------- F3 ----------
NEED = [("volume", "healix_prod.bronze.files", "READ VOLUME", "extract"), ("volume", "healix_prod.silver.files", "READ VOLUME", "publish"),
        ("volume", "healix_prod.silver.files", "WRITE VOLUME", "extract"), ("volume", "healix_prod.gold.files", "READ VOLUME", "publish"),
        ("volume", "healix_prod.gold.files", "WRITE VOLUME", "publish")]
save_json("b2-ch29/F3/required-access.json", {"identity": "svc-healix-weekly", "required": [
    {"type": t, "object": o, "privilege": p, "stage": s} for t, o, p, s in NEED],
    "must_be_refused": [{"type": "volume", "object": "healix_prod.bronze.files", "privilege": "WRITE VOLUME"},
                        {"type": "catalog", "object": "healix_prod", "privilege": "MANAGE"}]})
GRANTS = [["svc-healix-weekly", o, p] for _, o, p, _ in NEED[:4]] + [
    ["healix-analysts", "healix_prod.gold.files", "READ VOLUME"], ["healix-platform-admins", "healix_prod", "MANAGE"]]
save_csv("b2-ch29/F3/current-grants.csv", "principal,object,privilege", GRANTS)
save_csv("b2-ch29/F3/policy-change-log.csv", "time_utc,change_id,approved_by,action,principal,object,privilege", [
    ["2026-04-05T21:10:00Z", "SEC-118", "security review", "GRANT", "healix-analysts", "healix_prod.gold.files", "READ VOLUME"],
    ["2026-04-05T21:12:00Z", "SEC-118", "security review", "REVOKE", "healix-analysts", "healix_prod.gold.files", "WRITE VOLUME"],
    ["2026-04-05T21:12:00Z", "SEC-118", "security review", "REVOKE", "svc-healix-weekly", "healix_prod.gold.files", "WRITE VOLUME"]])
save_csv("b2-ch29/F3/stage-log.csv", "time_utc,run_id,stage,state,rows,detail", [
    ["2026-04-06T06:00:05Z", "run-0406", "sign-in", "SUCCEEDED", "", "token accepted for svc-healix-weekly"],
    ["2026-04-06T06:01:10Z", "run-0406", "extract", "SUCCEEDED", 382, "read bronze.files"],
    ["2026-04-06T06:02:30Z", "run-0406", "silver", "SUCCEEDED", 171, "wrote silver.files/run-0406; complete marker present"],
    ["2026-04-06T06:03:02Z", "run-0406", "publish", "FAILED", 0,
     "PERMISSION_DENIED: svc-healix-weekly does not have WRITE VOLUME on healix_prod.gold.files"]])

# ---------- F4 ----------
save_json("b2-ch29/F4/bundle-variables.json", {"variables": {"catalog": {"default": "healix_dev"}},
          "targets": {"dev": {"variables": {"catalog": "healix_dev"}}, "prod": {"variables": {"catalog": "healix_prod"}}}})
save_json("b2-ch29/F4/deploy-environment.json", {"command": "databricks bundle deploy --target prod", "runner": "release-runner-2",
          "started_by": "release pipeline", "environment": {"BUNDLE_VAR_catalog": "healix_dev", "DATABRICKS_HOST": "https://example.invalid"}})
save_json("b2-ch29/F4/rendered-job.json", {"target": "prod", "job": "healix-weekly-pack", "run_as": "svc-healix-weekly",
          "parameters": {"input": "/Volumes/healix_prod/bronze/files", "output_catalog": "healix_dev"}})
save_csv("b2-ch29/F4/run-list.csv", "run_id,target,started_utc,ended_utc,state", [
    ["run-0330", "prod", "2026-03-30T06:00:00Z", "2026-03-30T06:07:00Z", "SUCCEEDED"],
    ["run-0406", "prod", "2026-04-06T06:00:00Z", "2026-04-06T06:08:00Z", "SUCCEEDED"]])
H = [("healix_prod.gold.clinic_week", 11, "2026-03-30T06:06:00Z", "run-0330", "svc-healix-weekly", "OVERWRITE", 4),
     ("healix_prod.gold.weekly_summary", 11, "2026-03-30T06:05:40Z", "run-0330", "svc-healix-weekly", "OVERWRITE", 140),
     ("healix_dev.gold.clinic_week", 57, "2026-04-03T02:10:00Z", "dev-233", "dev-arun", "OVERWRITE", 4),
     ("healix_dev.gold.weekly_summary", 56, "2026-04-03T02:09:10Z", "dev-233", "dev-arun", "OVERWRITE", 140),
     ("healix_dev.silver.appointments", 80, "2026-04-03T02:05:00Z", "dev-233", "dev-arun", "OVERWRITE", 60),
     ("healix_dev.silver.appointments", 81, "2026-04-06T06:03:00Z", "run-0406", "svc-healix-weekly", "APPEND", 171),
     ("healix_dev.gold.weekly_summary", 57, "2026-04-06T06:06:10Z", "run-0406", "svc-healix-weekly", "OVERWRITE", 140),
     ("healix_dev.gold.clinic_week", 58, "2026-04-06T06:07:00Z", "run-0406", "svc-healix-weekly", "OVERWRITE", 4),
     ("healix_dev.silver.appointments", 82, "2026-04-06T07:15:00Z", "dev-240", "dev-arun", "APPEND", 12)]
save_csv("b2-ch29/F4/table-history.csv", "table,version,time_utc,run_id,identity,operation,rows_written", H)
save_csv("b2-ch29/F4/dev-access-log.csv", "time_utc,principal,table,action", [
    ["2026-04-06T05:40:00Z", "dev-mei", "healix_dev.gold.clinic_week", "SELECT"],
    ["2026-04-06T06:40:00Z", "dev-arun", "healix_dev.gold.clinic_week", "SELECT"],
    ["2026-04-06T07:14:00Z", "dev-arun", "healix_dev.silver.appointments", "SELECT"],
    ["2026-04-06T07:50:00Z", "contractor-07", "healix_dev.silver.appointments", "SELECT"]])

# ---------- F5 ----------
ON_TIME = [("E201", "HX-BLK", "check_in", "2026-03-30T00:10:00Z"), ("E202", "HX-BNE", "check_in", "2026-03-30T01:05:00Z"),
           ("E203", "HX-CBD", "check_in", "2026-03-30T03:20:00Z"), ("E204", "HX-PAR", "no_show", "2026-03-30T04:00:00Z"),
           ("E205", "HX-BLK", "check_in", "2026-03-31T00:15:00Z"), ("E206", "HX-BNE", "check_in", "2026-03-31T02:30:00Z"),
           ("E207", "HX-CBD", "check_in", "2026-03-31T05:00:00Z"), ("E208", "HX-PAR", "check_in", "2026-04-01T00:40:00Z"),
           ("E209", "HX-BLK", "check_in", "2026-04-01T02:10:00Z"), ("E210", "HX-CBD", "check_in", "2026-04-01T04:25:00Z"),
           ("E211", "HX-PAR", "check_in", "2026-04-02T01:00:00Z"), ("E212", "HX-BNE", "no_show", "2026-04-02T03:30:00Z"),
           ("E213", "HX-BLK", "check_in", "2026-04-03T00:05:00Z"), ("E214", "HX-CBD", "check_in", "2026-04-03T01:45:00Z"),
           ("E215", "HX-PAR", "check_in", "2026-04-03T06:00:00Z"), ("E216", "HX-CBD", "check_in", "2026-04-04T00:30:00Z"),
           ("E217", "HX-BLK", "check_in", "2026-04-05T01:20:00Z"), ("E218", "HX-PAR", "check_in", "2026-04-05T03:00:00Z"),
           ("E219", "HX-CBD", "check_in", "2026-04-06T05:40:00Z")]
rows = [[e, "A34-%04d" % (500 + k), c, t, at, at[:14] + "%02d:30Z" % (int(at[14:16]) + 4)] for k, (e, c, t, at) in enumerate(ON_TIME)]
LATE = [("E220", 519, "HX-CBD", "2026-04-05T08:10:00Z", "2026-04-06T06:20:00Z"), ("E221", 520, "HX-PAR", "2026-04-05T09:30:00Z", "2026-04-06T06:20:00Z"),
        ("E222", 521, "HX-BLK", "2026-04-06T07:00:00Z", "2026-04-06T07:05:00Z"), ("E223", 522, "HX-BLK", "2026-04-05T07:30:00Z", "2026-04-06T07:40:00Z"),
        ("E224", 523, "HX-BNE", "2026-04-01T03:00:00Z", "2026-04-06T08:15:00Z"), ("E225", 524, "HX-BNE", "2026-04-02T05:00:00Z", "2026-04-06T08:15:00Z"),
        ("E226", 525, "HX-CBD", "2026-04-03T02:00:00Z", "2026-04-06T08:15:00Z"), ("E225", 524, "HX-BNE", "2026-04-02T05:00:00Z", "2026-04-06T09:00:00Z"),
        ("E210", 509, "HX-CBD", "2026-04-01T04:25:00Z", "2026-04-06T09:00:00Z")]
rows += [[e, "A34-%04d" % n, c, "check_in", at, arrived] for e, n, c, at, arrived in LATE]
save_csv("b2-ch30/F5/events.csv", "event_id,appointment_id,facility_code,event_type,event_time_utc,ingest_time_utc", rows)
save_json("b2-ch30/F5/report-settings.json", {"week_start_local": "2026-03-30", "week_end_local": "2026-04-05",
          "report_cut_off_utc": "2026-04-06T06:00:00Z", "published_utc": "2026-04-06T06:04:00Z", "watermark_delay_hours": 24,
          "consumers": ["clinic managers", "operations director", "partner reporting feed"]})
save_csv("b2-ch30/F5/published-report.csv", "facility_code,attended", [["HX-BLK", 5], ["HX-BNE", 2], ["HX-CBD", 5], ["HX-PAR", 4]])

# ---------- F6 ----------
CODES = ["HX-BLK", "HX-BNE", "HX-CBD", "HX-PAR"]


def event(n):
    return {"event_id": "E%d" % n, "appointment_id": "A34-%04d" % (n + 300), "facility_code": CODES[n % 4], "event_type": "check_in",
            "event_time": "2026-04-0%dT%02d:15:00Z" % (6 + (n - 301) // 12, (n - 301) % 12)}


FILES = [[301, 302, 303, 304], [305, 306, 307, 308], [309, 310, 311, 312], [313, 314, 315, 316], [317, 318, 303, 319]]
for k, ids in enumerate(FILES, 1):
    save_lines("b2-ch30/F6/landing/events-%02d.json" % k, [event(n) for n in ids])
save_lines("b2-ch30/F6/after-recovery/events-06.json", [event(n) for n in (320, 321, 312, 322)])
save_csv("b2-ch30/F6/destination-table.csv", "event_id,facility_code,batch_id,source_file",
         [["E%d" % n, CODES[n % 4], k, "events-%02d.json" % (k + 1)] for k in range(3) for n in FILES[k]])
save_csv("b2-ch30/F6/destination-commits.csv", "version,time_utc,batch_id,rows_added,state", [
    [1, "2026-04-07T01:00:12Z", 0, 4, "COMMITTED"], [2, "2026-04-07T02:00:11Z", 1, 4, "COMMITTED"], [3, "2026-04-07T03:00:12Z", 2, 4, "COMMITTED"]])
save("b2-ch30/F6/checkpoint-listing.txt", "2026-04-07T03:30:00Z  checkpoints/events/metadata\n2026-04-07T03:30:00Z  checkpoints/events/offsets/0\n"
     "2026-04-07T03:30:00Z  checkpoints/events/offsets/1\n2026-04-07T03:30:00Z  checkpoints/events/offsets/2\n2026-04-07T03:30:00Z  checkpoints/events/offsets/3\n"
     "2026-04-07T03:30:00Z  checkpoints/events/commits/0\n2026-04-07T03:30:00Z  checkpoints/events/commits/1\n2026-04-07T03:30:00Z  checkpoints/events/commits/2\n"
     "2026-04-07T04:10:00Z  (no entries under checkpoints/events)\n")
save_csv("b2-ch30/F6/operations-log.csv", "time_utc,actor,event", [
    ["2026-04-07T03:59:40Z", "events stream", "batch 3 started: events-04.json"],
    ["2026-04-07T04:00:02Z", "storage lifecycle job", "deleted objects older than 0 days under checkpoints/"],
    ["2026-04-07T04:00:05Z", "events stream", "stopped: checkpoint files under checkpoints/events cannot be read"],
    ["2026-04-07T04:05:00Z", "ingestion", "delivered events-05.json to landing/events"]])

# ---------- F7 ----------
save_csv("b2-ch30/F7/run-log.csv", "run_id,trigger,partition,scheduled_utc,start_utc,end_utc,input_version,state", [
    ["R-0500", "schedule", "2026-03-30", "2026-04-06T05:00:00Z", "2026-04-06T05:00:04Z", "2026-04-06T05:24:04Z", 41, "SUCCEEDED"],
    ["R-0600", "schedule", "2026-03-30", "2026-04-06T06:00:00Z", "2026-04-06T06:00:04Z", "2026-04-06T07:25:04Z", 41, "SUCCEEDED"],
    ["R-0700", "schedule", "2026-03-30", "2026-04-06T07:00:00Z", "2026-04-06T07:00:04Z", "2026-04-06T07:20:04Z", 42, "SUCCEEDED"]])
OLD, NEW = {"HX-BLK": 28, "HX-BNE": 29, "HX-CBD": 28, "HX-PAR": 22}, {"HX-BLK": 28, "HX-BNE": 29, "HX-CBD": 29, "HX-PAR": 24}
writes = []
for run, when, version, values in (("R-0500", "2026-04-06T05:23:50Z", 41, OLD), ("R-0700", "2026-04-06T07:19:50Z", 42, NEW),
                                   ("R-0600", "2026-04-06T07:24:50Z", 41, OLD)):
    writes += [[when, run, "gold.clinic_attendance", "OVERWRITE", version, code, values[code]] for code in CODES]
    if run != "R-0500":
        writes.append([when, run, "gold.attendance_ledger", "APPEND", version, "ALL", sum(values.values())])
save_csv("b2-ch30/F7/partition-writes.csv", "written_utc,run_id,table,mode,input_version,facility_code,attended", writes)
save_json("b2-ch30/F7/schedule.json", {"job": "healix-attendance-refresh", "schedule": "every hour at minute 0", "max_concurrent_runs": 4,
          "usual_duration_minutes": 24, "timeout_minutes": None, "writer_checks_input_version": False})

# ---------- F8 ----------
save_csv("b2-ch30/F8/run-registry.csv", "run_id,job,attempt_token,started_utc,ended_utc,last_heartbeat_utc,state,published", [
    ["run-021", "weekly-pack", "t-7a10", "2026-03-30T06:00:00Z", "2026-03-30T06:09:00Z", "2026-03-30T06:09:00Z", "SUCCEEDED", "true"],
    ["run-022", "weekly-pack", "t-91c4", "2026-04-06T06:00:00Z", "2026-04-06T06:03:10Z", "2026-04-06T06:03:05Z", "FAILED", "false"],
    ["run-023", "weekly-pack", "t-b2e8", "2026-04-06T06:30:00Z", "2026-04-06T06:36:00Z", "2026-04-06T06:36:00Z", "FAILED", "false"],
    ["cdc-118", "appointments-cdc", "t-c5d0", "2026-04-06T06:50:00Z", "", "2026-04-06T07:09:30Z", "RUNNING", "false"]])
F8 = [("weekly_pack/part-00000-t-7a10.csv", 85, "2026-03-30T06:05:00Z"), ("weekly_pack/part-00001-t-7a10.csv", 80, "2026-03-30T06:05:20Z"),
      ("weekly_pack/part-00000-t-91c4.csv", 43, "2026-04-06T06:02:10Z"), ("weekly_pack/part-00001-t-91c4.csv", 43, "2026-04-06T06:02:40Z"),
      ("weekly_pack/part-00000-t-b2e8.csv", 85, "2026-04-06T06:33:00Z"), ("weekly_pack/part-00001-t-b2e8.csv", 85, "2026-04-06T06:33:30Z"),
      ("appointments_cdc/part-00000-t-c5d0.csv", 9, "2026-04-06T07:05:00Z"), ("appointments_cdc/part-00001-t-c5d0.csv", 5, "2026-04-06T07:09:00Z")]
save_csv("b2-ch30/F8/staging-files.csv", "path,rows,modified_utc", [["staging/" + p, n, t] for p, n, t in F8])
save_csv("b2-ch30/F8/job-log.csv", "time_utc,run_id,level,message", [
    ["2026-04-06T06:02:40Z", "run-022", "INFO", "wrote staging part 2 of 4"],
    ["2026-04-06T06:03:10Z", "run-022", "ERROR", "worker lost; run ended before publication"],
    ["2026-04-06T06:33:30Z", "run-023", "INFO", "wrote staging part 2 of 2"],
    ["2026-04-06T06:35:40Z", "run-023", "INFO", "read staging/weekly_pack/ written since 2026-04-06T00:00:00Z: 256 rows"],
    ["2026-04-06T06:36:00Z", "run-023", "ERROR", "publication check failed: 170 appointments expected, 256 read"]])

# ---------- F9 ----------
week = practice_week(FX)
save_csv("b2-ch30/F9/appointments.csv", "appointment_id,facility_code,local_date,status,record_type",
         [[r["appointment_id"], r["facility_code"], r["local_date"], r["status"],
           "" if r["facility_code"] in ("HX-PAR", "HX-BNE") and r["local_date"] >= "2026-04-02" else "patient"] for r in week]
         + [["TEST-%02d" % k, code, "2026-04-02", "attended", "test"] for k, code in enumerate(CODES, 1)])
save("b2-ch30/F9/transform.sql", """-- clinic_attendance, release 2026-04-01: leave the training department's records out of the report
SELECT facility_code,
       COUNT(*) AS scheduled,
       SUM(CASE WHEN status = 'attended' THEN 1 ELSE 0 END) AS attended
FROM silver.appointments
WHERE record_type <> 'test'
GROUP BY facility_code
ORDER BY facility_code
""")
save_csv("b2-ch30/F9/front-desk-totals.csv", "facility_code,scheduled,attended", [
    ["HX-BLK", 42, 28], ["HX-BNE", 43, 29], ["HX-CBD", 43, 29], ["HX-PAR", 42, 24]])
save_csv("b2-ch30/F9/run-log.csv", "time_utc,run_id,level,message", [
    ["2026-04-06T06:00:03Z", "run-0406", "INFO", "read silver.appointments"], ["2026-04-06T06:01:40Z", "run-0406", "INFO", "wrote gold.clinic_attendance: 4 rows"],
    ["2026-04-06T06:01:44Z", "run-0406", "INFO", "all tasks succeeded; errors 0; warnings 0"]])

# ---------- F10 ----------
KIOSKS = [("K-%03d" % n, CODES[n % 4]) for n in range(1, 41)]
save_csv("b2-ch30/F10/kiosks.csv", "device_id,facility_code", KIOSKS)
save_csv("b2-ch30/F10/pings-week-1.csv", "device_id,pings", [[d, 25000] for d, _ in KIOSKS])
save_csv("b2-ch30/F10/pings-week-2.csv", "device_id,pings", [[d, 805000 if d == "K-017" else 5000] for d, _ in KIOSKS])
save_json("b2-ch30/F10/job-settings.json", {"join": "pings with kiosks on device_id", "partitions": 16, "task_note": "each ping is one row; the job counts pings for each clinic"})
print("fixtures written to", FX)
