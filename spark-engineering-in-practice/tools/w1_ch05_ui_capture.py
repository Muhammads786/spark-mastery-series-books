# tools/w1_ch05_ui_capture.py
# C-04 Chapter 5 UI capture without tunnels: runs a Chapter 5 program with --hold, reads the Spark UI
# REST API (/api/v1) at the printed UI URL, takes headless screenshots of the Jobs tab, the A5 job,
# one of its stages and its SQL execution, then presses Enter and records the program's own summary.
# usage: python tools/w1_ch05_ui_capture.py PROGRAM.py EVIDENCE_DIR [GROUP_ID]
# exit: 0 captures complete; 1 capture or program problem; 2 usage.
import json, os, re, subprocess, sys, time, urllib.request

if len(sys.argv) not in (3, 4):
    print("usage: python tools/w1_ch05_ui_capture.py PROGRAM.py EVIDENCE_DIR [GROUP_ID]", file=sys.stderr)
    sys.exit(2)
program, evidence = sys.argv[1], sys.argv[2]
group = sys.argv[3] if len(sys.argv) == 4 else "ch05-A5-write-daily"
if os.path.exists(evidence):
    print(f"refusing: {evidence} exists (fresh evidence folder required)", file=sys.stderr)
    sys.exit(2)
os.makedirs(evidence)


def get(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def save(name, obj):
    with open(os.path.join(evidence, name), "w") as f:
        json.dump(obj, f, indent=2, sort_keys=True)
    print(f"saved {name}")


proc = subprocess.Popen([sys.executable, program, "--hold"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT, text=True, bufsize=1)
before, url = [], None
for line in proc.stdout:
    before.append(line)
    m = re.match(r"UI open at (\S+) ", line)
    if m:
        url = m.group(1)
        break
problems = []
if url is None:
    problems.append("program ended before the hold line")
else:
    print(f"hold line seen; UI {url}")
    try:
        apps = get(f"{url}/api/v1/applications")
        save("applications.json", apps)
        app_id = apps[0]["id"]
        jobs = get(f"{url}/api/v1/applications/{app_id}/jobs")
        stages = get(f"{url}/api/v1/applications/{app_id}/stages")
        sql = get(f"{url}/api/v1/applications/{app_id}/sql?details=true&planDescription=true")
        save("jobs.json", jobs); save("stages.json", stages); save("sql.json", sql)
        target = sorted([j for j in jobs if j.get("jobGroup") == group], key=lambda j: j["jobId"])
        print(f"jobs under {group}: {[j['jobId'] for j in target]}")
        if not target:
            problems.append(f"no job with jobGroup {group} in the REST jobs list")
        else:
            job = target[-1]
            done = {s["stageId"] for s in stages if s.get("status") == "COMPLETE"}
            run_stages = [s for s in job["stageIds"] if s in done]
            stage_id = sorted(run_stages)[0] if run_stages else job["stageIds"][0]
            stage = [s for s in stages if s["stageId"] == stage_id]
            print(f"G1 job {job['jobId']} description: {job.get('description')}")
            print(f"G3 stage {stage_id} numTasks: {stage[0]['numTasks'] if stage else 'n/a'}")
            execs = [e for e in sql if job["jobId"] in (e.get("successJobIds", []) + e.get("failedJobIds", [])
                                                         + e.get("runningJobIds", []))]
            exec_id = execs[0]["id"] if execs else None
            print(f"G2 SQL execution for job {job['jobId']}: {exec_id}"
                  + (f" ({execs[0].get('description')})" if execs else ""))
            if execs:
                names = [n.get("nodeName", "") for n in execs[0].get("nodes", [])]
                print(f"G4 Exchange present: {any('Exchange' in n for n in names)}; "
                      f"Scan csv present: {any(n.startswith('Scan csv') for n in names)}")
            from playwright.sync_api import sync_playwright
            pages = [("jobs-tab.png", f"{url}/jobs/"), (f"job-{job['jobId']}.png", f"{url}/jobs/job/?id={job['jobId']}"),
                     (f"stage-{stage_id}.png", f"{url}/stages/stage/?id={stage_id}&attempt=0")]
            if exec_id is not None:
                pages.append((f"sql-execution-{exec_id}.png", f"{url}/SQL/execution/?id={exec_id}"))
            with sync_playwright() as p:
                browser = p.chromium.launch()
                page = browser.new_page(viewport={"width": 1400, "height": 1000})
                for name, target_url in pages:
                    page.goto(target_url, wait_until="networkidle")
                    page.screenshot(path=os.path.join(evidence, name), full_page=True)
                    print(f"saved {name}")
                browser.close()
    except Exception as exc:
        problems.append(f"{type(exc).__name__}: {exc}")
try:
    proc.stdin.write("\n"); proc.stdin.flush()
except BrokenPipeError:
    pass
after = proc.stdout.read()
rc = proc.wait()
with open(os.path.join(evidence, "program-stdout.txt"), "w") as f:
    f.write("".join(before) + after)
summary = [l for l in ("".join(before) + after).splitlines() if l.startswith(("VERIFY", "BUSINESS"))]
print("program summary: " + " | ".join(summary))
print(f"program exit={rc}")
for p_ in problems:
    print(f"CAPTURE PROBLEM: {p_}")
print("CAPTURE OK" if not problems else "CAPTURE FAILED")
sys.exit(0 if not problems else 1)
