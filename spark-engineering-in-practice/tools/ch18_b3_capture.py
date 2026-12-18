"""Chapter 18 B3 capture for W2-CH18-B3 (Section 18.7, optional [S]): the SQL / DataFrame detail of A4.

Run while labs/ch18/healix_parity.py waits in --pause (application live). Facts come from the driver
REST API (jobs and SQL executions, raw JSON saved as evidence); the picture from a headless browser at the
uiWebUrl the application printed. The SQL execution chosen is the one whose jobs are A4's (job group
ch18-A4-count-missing: missing.count(), the exceptAll planned as a union of both sides with a marker
column, an aggregate per distinct row and a Generate that re-creates the surplus copies). Nothing in the
picture is checked (Section 18.7 is [observed]).
"""
import json
import os

from spark_ui_capture import app_id_of, rest_json, save_text, screenshot

A4_GROUP = "ch18-A4-count-missing"


def capture(ui_url, out_dir):
    app_id = app_id_of(ui_url)
    print("B3 application %s at %s" % (app_id, ui_url))
    jobs_url, jobs_raw, jobs = rest_json(ui_url, app_id, "/jobs")
    save_text(os.path.join(out_dir, "ch18-rest-jobs.json"), jobs_raw)
    for j in sorted(jobs, key=lambda j: j["jobId"]):
        print("job %d group=%s status=%s description=%s" % (j["jobId"], j.get("jobGroup"), j["status"],
                                                            j.get("description")))
    a4_ids = set(j["jobId"] for j in jobs if j.get("jobGroup") == A4_GROUP)
    print("A4 jobs: %s" % sorted(a4_ids))
    sql_url, sql_raw, sql = rest_json(ui_url, app_id, "/sql?details=false")
    save_text(os.path.join(out_dir, "ch18-rest-sql.json"), sql_raw)
    exec_id = None
    for q in sql:
        ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
        print("sql execution %s jobs=%s description=%s" % (q.get("id"), sorted(ids), q.get("description")))
        if ids & a4_ids:
            exec_id = q["id"]
    if exec_id is None:
        raise RuntimeError("no SQL execution holds an A4 job (%s)" % sorted(a4_ids))
    d_url, d_raw, _ = rest_json(ui_url, app_id, "/sql/%s?details=true&planDescription=true" % exec_id)
    save_text(os.path.join(out_dir, "ch18-rest-sql-%s.json" % exec_id), d_raw)
    print("A4 SQL execution %s (request URL: %s)" % (exec_id, d_url))
    shots = [
        {"url": ui_url + "/SQL/execution/?id=%s" % exec_id, "path": os.path.join(out_dir, "W2-CH18-B3-sql-a4.png"),
         "actions": [("wait_selector", "#plan-viz-graph svg"), ("wait_ms", 1500)],
         "caption": "W2-CH18-B3 SQL / DataFrame query %s for A4 (missing.count(), df_rep.exceptAll(sql_rep)): the "
                    "union of both sides with a marker column, the aggregate per distinct row and the Generate "
                    "that re-creates the surplus copies [observed]." % exec_id},
    ]
    paths = screenshot(shots)
    facts = {"app_id": app_id, "ui_url": ui_url, "a4_jobs": sorted(a4_ids), "sql_execution": exec_id,
             "screenshots": paths}
    save_text(os.path.join(out_dir, "ch18-b3-facts.json"), json.dumps(facts, indent=2) + "\n")
    return paths
