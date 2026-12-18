"""Chapter 8 B3 captures for W2-CH08-B4..B7 (Jobs tab; A6 job DAG; window stage
summary metrics + task table sorted by shuffle read records; SQL detail for A6).

Run while labs/ch08/healix_clinic_refs.py waits in --pause (application live).
Facts come from the driver REST API; pictures from a headless browser at the
uiWebUrl the application printed. Raw JSON of jobs, stages/<window stage> and
taskList is saved as evidence (ex01 v4 section 11 item 5, RA-2).
"""
import json
import os

from spark_ui_capture import app_id_of, rest_json, save_text, screenshot

A6_GROUP = "ch08-A6-clinic-summary"


def capture(ui_url, out_dir):
    app_id = app_id_of(ui_url)
    print("B3 application %s at %s" % (app_id, ui_url))
    jobs_url, jobs_raw, jobs = rest_json(ui_url, app_id, "/jobs")
    save_text(os.path.join(out_dir, "rest-jobs.json"), jobs_raw)
    a6 = sorted((j for j in jobs if j.get("jobGroup") == A6_GROUP), key=lambda j: j["jobId"])
    print("A6 jobs: %s" % [(j["jobId"], j["status"], j["stageIds"], j.get("description")) for j in a6])
    for j in sorted(jobs, key=lambda j: j["jobId"]):
        print("job %d group=%s status=%s description=%s" % (j["jobId"], j.get("jobGroup"), j["status"],
                                                            j.get("description")))
    stage_ids = sorted(set(s for j in a6 for s in j["stageIds"]))
    window = None
    for sid in stage_ids:
        url, raw, atts = rest_json(ui_url, app_id, "/stages/%d" % sid)
        for a in atts:
            print("stage %d.%d status=%s numTasks=%d inputRecords=%d shuffleRead=%d shuffleWrite=%d"
                  % (a["stageId"], a["attemptId"], a["status"], a["numTasks"], a["inputRecords"],
                     a["shuffleReadRecords"], a["shuffleWriteRecords"]))
            if a["status"] == "COMPLETE" and a["shuffleReadRecords"] > 0:
                window = a
                save_text(os.path.join(out_dir, "rest-stage-%d.json" % sid), raw)
                print("window stage request URL: %s" % url)
    sid, aid, n = window["stageId"], window["attemptId"], window["numTasks"]
    t_url, t_raw, tasks = rest_json(ui_url, app_id, "/stages/%d/%d/taskList?offset=0&length=%d" % (sid, aid, n + 1))
    save_text(os.path.join(out_dir, "rest-taskList-%d-%d.json" % (sid, aid)), t_raw)
    print("taskList request URL: %s (entries=%d)" % (t_url, len(tasks)))
    sql_url, sql_raw, sql = rest_json(ui_url, app_id, "/sql?details=false")
    a6_ids = set(j["jobId"] for j in a6)
    exec_id = None
    for q in sql:
        ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
        print("sql execution %s jobs=%s description=%s" % (q.get("id"), sorted(ids), q.get("description")))
        if ids & a6_ids and exec_id is None:
            exec_id = q["id"]
    save_text(os.path.join(out_dir, "rest-sql.json"), sql_raw)
    main_job = a6[-1]["jobId"]
    shots = [
        {"url": ui_url + "/jobs/", "path": os.path.join(out_dir, "W2-CH08-B4-jobs-tab.png"),
         "caption": "W2-CH08-B4 Jobs tab after a normal run with --pause: job descriptions ch08-A1- ... ch08-A6-; "
                    "every job Succeeded; A6 lists %d jobs (%s)." % (len(a6), ", ".join(str(i) for i in sorted(a6_ids)))},
        {"url": ui_url + "/jobs/job/?id=%d" % main_job, "path": os.path.join(out_dir, "W2-CH08-B5-a6-job-dag.png"),
         "actions": [("click_selector", "span.expand-dag-viz"), ("wait_selector", "#dag-viz-graph svg"),
                     ("wait_ms", 1500)],
         "caption": "W2-CH08-B5 Job page for A6 job %d: DAG visualisation, scan stage and window stage on either "
                    "side of the Exchange." % main_job},
        {"url": ui_url + "/stages/stage/?id=%d&attempt=%d" % (sid, aid),
         "path": os.path.join(out_dir, "W2-CH08-B6-window-stage.png"),
         "actions": [("wait_selector", "#active-tasks-table th:has-text('Shuffle Read Size / Records')"), ("wait_ms", 1000),
                     ("click_selector", "#active-tasks-table th:has-text('Shuffle Read Size / Records')"), ("wait_ms", 800),
                     ("click_selector", "#active-tasks-table th:has-text('Shuffle Read Size / Records')"), ("wait_ms", 1200)],
         "caption": "W2-CH08-B6 Window stage %d.%d: summary metrics and tasks table sorted by shuffle read records "
                    "(%d tasks)." % (sid, aid, n)},
        {"url": ui_url + "/SQL/execution/?id=%s" % exec_id, "path": os.path.join(out_dir, "W2-CH08-B7-sql-a6.png"),
         "actions": [("wait_selector", "#plan-viz-graph svg"), ("wait_ms", 1500)],
         "caption": "W2-CH08-B7 SQL / DataFrame query %s for A6: Exchange, Sort and Window nodes with their "
                    "metrics." % exec_id},
    ]
    paths = screenshot(shots)
    facts = {"app_id": app_id, "ui_url": ui_url, "a6_jobs": sorted(a6_ids), "stage_ids": stage_ids,
             "window_stage": [sid, aid, n], "sql_execution": exec_id, "screenshots": paths}
    save_text(os.path.join(out_dir, "b3-facts.json"), json.dumps(facts, indent=2) + "\n")
    return paths
