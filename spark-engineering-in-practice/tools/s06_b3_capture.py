"""Session S06 B3 capture (the optional [S] "See it" boxes): SQL / DataFrame details of chosen action labels,
and optional extra UI pages (for example the Stages page). The S05 capture plan with one addition: pages.

Run while a chapter application waits in --pause (application live). Facts come from the driver REST API
(jobs and SQL executions, raw JSON saved as evidence); the pictures from a headless browser at the uiWebUrl
the application printed. For each (label, job group, caption) the SQL execution chosen is the last one that
holds a job of that group. Nothing in the pictures is checked (the "See it" sections are [observed]).
    capture(ui_url, out_dir, prefix="ch23", box="W2-CH23-B5", groups=[("A3", "ch23-A3-report-csv", "...")],
            pages=[("/stages/", "stages", "the Stages page")])
"""
import json
import os

from spark_ui_capture import app_id_of, rest_json, save_text, screenshot


def capture(ui_url, out_dir, prefix, box, groups, pages=()):
    app_id = app_id_of(ui_url)
    print("B3 application %s at %s" % (app_id, ui_url))
    jobs_url, jobs_raw, jobs = rest_json(ui_url, app_id, "/jobs")
    save_text(os.path.join(out_dir, "%s-rest-jobs.json" % prefix), jobs_raw)
    for j in sorted(jobs, key=lambda j: j["jobId"]):
        print("job %d group=%s status=%s description=%s" % (j["jobId"], j.get("jobGroup"), j["status"],
                                                            j.get("description")))
    sql_url, sql_raw, sql = rest_json(ui_url, app_id, "/sql?details=false&offset=0&length=100000")  # the REST default length is 20
    save_text(os.path.join(out_dir, "%s-rest-sql.json" % prefix), sql_raw)
    for q in sql:
        ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
        print("sql execution %s jobs=%s description=%s" % (q.get("id"), sorted(ids), q.get("description")))
    shots, facts = [], {"app_id": app_id, "ui_url": ui_url, "box": box}
    for label, group, what in groups:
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
        save_text(os.path.join(out_dir, "%s-rest-sql-%s.json" % (prefix, exec_id)), d_raw)
        print("%s SQL execution %s (request URL: %s)" % (label, exec_id, d_url))
        facts["%s_jobs" % label.lower()] = sorted(job_ids)
        facts["%s_sql_execution" % label.lower()] = exec_id
        shots.append({"url": ui_url + "/SQL/execution/?id=%s" % exec_id,
                      "path": os.path.join(out_dir, "%s-sql-%s.png" % (box, label.lower())),
                      "actions": [("wait_selector", "#plan-viz-graph svg"), ("wait_ms", 1500)],
                      "caption": "%s SQL / DataFrame query %s for %s [observed]." % (box, exec_id, what)})
    for suffix, name, what in pages:
        shots.append({"url": ui_url + suffix, "path": os.path.join(out_dir, "%s-%s.png" % (box, name)),
                      "actions": [("wait_ms", 1500)], "caption": "%s %s [observed]." % (box, what)})
    paths = screenshot(shots)
    facts["screenshots"] = paths
    save_text(os.path.join(out_dir, "%s-b3-facts.json" % prefix), json.dumps(facts, indent=2) + "\n")
    return paths
