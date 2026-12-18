"""Chapter 17 B3 capture for W2-CH17-B4 (Section 17.7, optional [S]): the SQL / DataFrame detail of A5 and A8.

Run while labs/ch17/healix_documents.py waits in --pause (application live). Facts come from the driver
REST API (jobs and SQL executions, raw JSON saved as evidence); the pictures from a headless browser at the
uiWebUrl the application printed. The SQL executions chosen are the ones whose jobs are A5's (job group
ch17-A5-line-totals: the Generate explode(items) node) and A8's (job group ch17-A8-collect-daily: the two
HashAggregate pairs meeting in a join after aggregation). Nothing in the pictures is checked (Section 17.7
is [observed]).
"""
import json
import os

from spark_ui_capture import app_id_of, rest_json, save_text, screenshot

GROUPS = (("A5", "ch17-A5-line-totals",
           "A5 (count and sum of line_amount over the lines): the Generate explode(items) node that flattens the list"),
          ("A8", "ch17-A8-collect-daily",
           "A8 (per_day.collect()): two HashAggregate pairs, one over the visits and one over the lines, meeting "
           "in a join after aggregation"))


def capture(ui_url, out_dir):
    app_id = app_id_of(ui_url)
    print("B3 application %s at %s" % (app_id, ui_url))
    jobs_url, jobs_raw, jobs = rest_json(ui_url, app_id, "/jobs")
    save_text(os.path.join(out_dir, "ch17-rest-jobs.json"), jobs_raw)
    for j in sorted(jobs, key=lambda j: j["jobId"]):
        print("job %d group=%s status=%s description=%s" % (j["jobId"], j.get("jobGroup"), j["status"],
                                                            j.get("description")))
    sql_url, sql_raw, sql = rest_json(ui_url, app_id, "/sql?details=false")
    save_text(os.path.join(out_dir, "ch17-rest-sql.json"), sql_raw)
    for q in sql:
        ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
        print("sql execution %s jobs=%s description=%s" % (q.get("id"), sorted(ids), q.get("description")))
    shots, facts = [], {"app_id": app_id, "ui_url": ui_url}
    for label, group, what in GROUPS:
        job_ids = set(j["jobId"] for j in jobs if j.get("jobGroup") == group)
        print("%s jobs: %s" % (label, sorted(job_ids)))
        exec_id = None
        for q in sql:
            ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
            if ids & job_ids:
                exec_id = q["id"]
        if exec_id is None:
            raise RuntimeError("no SQL execution holds an %s job (%s)" % (label, sorted(job_ids)))
        d_url, d_raw, _ = rest_json(ui_url, app_id, "/sql/%s?details=true&planDescription=true" % exec_id)
        save_text(os.path.join(out_dir, "ch17-rest-sql-%s.json" % exec_id), d_raw)
        print("%s SQL execution %s (request URL: %s)" % (label, exec_id, d_url))
        facts["%s_jobs" % label.lower()] = sorted(job_ids)
        facts["%s_sql_execution" % label.lower()] = exec_id
        shots.append({"url": ui_url + "/SQL/execution/?id=%s" % exec_id,
                      "path": os.path.join(out_dir, "W2-CH17-B4-sql-%s.png" % label.lower()),
                      "actions": [("wait_selector", "#plan-viz-graph svg"), ("wait_ms", 1500)],
                      "caption": "W2-CH17-B4 SQL / DataFrame query %s for %s [observed]." % (exec_id, what)})
    paths = screenshot(shots)
    facts["screenshots"] = paths
    save_text(os.path.join(out_dir, "ch17-b3-facts.json"), json.dumps(facts, indent=2) + "\n")
    return paths
