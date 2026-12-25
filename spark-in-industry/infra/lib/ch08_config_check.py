"""Book 2, Chapter 8, platform lab b2-ch08: does the deployed job read the landing path that book2.toml names?

    databricks jobs get JOB_ID --output json | python3 ch08_config_check.py book2.toml > config.json

The comparison is done in Python, not with `jq --arg name /Volumes/...`. On Windows (UCRT64 / Git Bash) the MSYS
runtime rewrites an argument that starts with "/" into a Windows path before a native jq.exe sees it, so the jq
comparison could never match. Python receives the path unchanged. Carriage returns and surrounding spaces are ignored.
The job definition is read from standard input: the deployed job ("settings"."tasks") or, if that has no
spark_python_task parameters, the run record ("tasks").
"""
import json
import sys
import tomllib


def clean(value):
    return str(value).replace("\r", "").strip()


def parameters(job):
    found = []
    for holder in (job.get("settings") or {}, job):
        for task in holder.get("tasks") or []:
            found.extend((task.get("spark_python_task") or {}).get("parameters") or [])
        if found:
            break
    return [clean(p) for p in found]


def main():
    with open(sys.argv[1], "rb") as fh:
        landing = clean(tomllib.load(fh)["paths"]["landing"])
    raw = sys.stdin.buffer.read().decode("utf-8-sig", errors="replace").replace("\r\n", "\n")
    job = json.loads(raw)
    params = parameters(job)
    result = {"uses_configured_input": landing in params, "configured_input": landing, "job_parameters": params}
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
