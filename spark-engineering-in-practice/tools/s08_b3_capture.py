"""Session S08 B3 capture (the optional [S] "See it" boxes of Chapters 28-30).

Chapters 28 and 29: run while the chapter application waits in --pause (application live). Facts come from the
driver REST API (jobs and SQL executions, raw JSON saved as evidence); the pictures from a headless browser at the
uiWebUrl the application printed: the Structured Streaming tab (/StreamingQuery/) and one query run's statistics
page (/StreamingQuery/statistics/?id=<runId>; the run ID is read from the application's PROGRESS JSON line, the REST
API has no Structured Streaming endpoint), plus the SQL / DataFrame query of chosen job groups. Chapter 30 has no
--pause (Section 30.7): its box is a terminal listing of the checkpoint between run 2 and run 3, which the notebook
renders from the commands' own output as a local HTML page and photographs with the same browser (no terminal
window exists in a Colab runtime). Nothing in the pictures is checked (the "See it" sections are [observed]).
"""
import html
import json
import os
import re
import urllib.request

from spark_ui_capture import app_id_of, rest_json, save_text, screenshot


def text_html(path, title, blocks):
    """Write a terminal-style page: each (command, output) block as a prompt line and its output."""
    body = "".join("<div style='margin-bottom:14px'><span style='color:#7ec699'>$ %s</span>\n%s</div>" % (
        html.escape(cmd), html.escape(out)) for cmd, out in blocks)
    text = ("<html><head><meta charset='utf-8'><title>%s</title></head><body style='background:#1e1e1e;color:#ddd;"
            "font-family:monospace;font-size:15px;padding:16px'><div style='color:#aaa'>%s</div><pre style='white-space:pre-wrap;word-break:break-all;max-width:1500px'>%s</pre>"
            "</body></html>" % (html.escape(title), html.escape(title), body))
    save_text(path, text)
    return path


def capture_text(out_dir, box, name, caption, blocks):
    page = text_html(os.path.join(out_dir, "%s-%s.html" % (box, name)), "%s %s" % (box, caption), blocks)
    return screenshot([{"url": "file://" + os.path.abspath(page), "path": os.path.join(out_dir, "%s-%s.png" % (box, name)),
                        "actions": [("wait_ms", 300)],
                        "caption": "%s %s: rendered from the commands' output (no terminal window in Colab) [observed]."
                                   % (box, caption)}])


def streaming_runs(ui_url, timeout=5.0):
    """The finished query runs listed on the Structured Streaming tab: (name, status, id, run_id, start), oldest first.

    The driver REST API has no Structured Streaming endpoint, so the tab's own HTML table is read (raw HTML saved)."""
    with urllib.request.urlopen(ui_url + "/StreamingQuery/?completed.pageSize=100", timeout=timeout) as resp:
        text = resp.read().decode("utf-8", "replace")
    runs = []
    for row in re.findall(r"<tr>(.*?)</tr>", text, re.S):
        cells = [re.sub(r"<[^>]+>", "", c).strip() for c in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)]
        if len(cells) >= 5 and re.fullmatch(r"[0-9a-f-]{36}", cells[3]):
            runs.append(tuple(cells[:5]))
    return sorted(runs, key=lambda r: r[4]), text


def capture(ui_url, out_dir, prefix, box, streams=(), groups=()):
    """streams: (shot name, query name, index among its runs oldest first, caption); groups: (label, job group, caption)."""
    app_id = app_id_of(ui_url)
    print("B3 application %s at %s" % (app_id, ui_url))
    runs, tab_html = streaming_runs(ui_url)
    save_text(os.path.join(out_dir, "%s-streaming-tab.html" % prefix), tab_html)
    for r in runs:
        print("B3 query run name=%s status=%s id=%s runId=%s start=%s" % r)
    _, jobs_raw, jobs = rest_json(ui_url, app_id, "/jobs")
    save_text(os.path.join(out_dir, "%s-rest-jobs.json" % prefix), jobs_raw)
    _, sql_raw, sql = rest_json(ui_url, app_id, "/sql?details=false&offset=0&length=100000")
    save_text(os.path.join(out_dir, "%s-rest-sql.json" % prefix), sql_raw)
    print("B3 jobs=%d sql executions=%d" % (len(jobs), len(sql)))
    shots = [{"url": ui_url + "/StreamingQuery/", "path": os.path.join(out_dir, "%s-streaming-tab.png" % box),
              "actions": [("wait_ms", 1500)], "caption": "%s the Structured Streaming tab [observed]." % box}]
    facts = {"app_id": app_id, "ui_url": ui_url, "box": box, "streams": {}}
    for name, qname, index, what in streams:
        mine = [r for r in runs if r[0] == qname]
        if len(mine) <= index:
            raise RuntimeError("query %s has %d runs on the tab; run %d asked for" % (qname, len(mine), index + 1))
        run_id = mine[index][3]
        facts["streams"][name] = {"query": qname, "id": mine[index][2], "run_id": run_id}
        shots.append({"url": ui_url + "/StreamingQuery/statistics/?id=%s" % run_id,
                      "path": os.path.join(out_dir, "%s-%s.png" % (box, name)),
                      "actions": [("wait_ms", 3000)], "caption": "%s %s (run ID %s) [observed]." % (box, what, run_id)})
    for label, group, what in groups:
        job_ids = set(j["jobId"] for j in jobs if j.get("jobGroup") == group)
        exec_id = None
        for q in sql:
            ids = set(q.get("successJobIds", []) + q.get("runningJobIds", []) + q.get("failedJobIds", []))
            if ids & job_ids:
                exec_id = q["id"]
        if exec_id is None:
            raise RuntimeError("no SQL execution holds a %s job (%s)" % (label, sorted(job_ids)))
        _, d_raw, _ = rest_json(ui_url, app_id, "/sql/%s?details=true&planDescription=true" % exec_id)
        save_text(os.path.join(out_dir, "%s-rest-sql-%s.json" % (prefix, exec_id)), d_raw)
        facts["%s_sql_execution" % label.lower()] = exec_id
        shots.append({"url": ui_url + "/SQL/execution/?id=%s" % exec_id,
                      "path": os.path.join(out_dir, "%s-sql-%s.png" % (box, label.lower())),
                      "actions": [("wait_selector", "#plan-viz-graph svg"), ("wait_ms", 1500)],
                      "caption": "%s SQL / DataFrame query %s for %s [observed]." % (box, exec_id, what)})
    paths = screenshot(shots)
    facts["screenshots"] = paths
    save_text(os.path.join(out_dir, "%s-b3-facts.json" % prefix), json.dumps(facts, indent=2) + "\n")
    return paths
