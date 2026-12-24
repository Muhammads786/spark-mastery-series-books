"""Book 1 GitHub-hosted validation: never claims managed Colab evidence."""
import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import sys
import tempfile
import time
import traceback
import zipfile
from datetime import datetime, timezone
from pathlib import Path

FULL = ["setup-check"] + [f"ch{i:02d}" for i in range(2, 35)] + ["ch21", "ch27", "ch31", "ch32", "ch33", "ch34"]
BOOK = Path("spark-engineering-in-practice/notebooks")
FIELDS = ["index", "notebook", "status", "execution", "met", "mismatched", "recorded", "seconds", "sha256", "native_zip", "commit", "error"]

def plan(suite, chapter):
    if suite == "smoke":
        return FULL[:2]
    if suite == "full":
        return FULL
    if suite == "single" and chapter in FULL:
        return [chapter]
    raise ValueError("Single notebook must be setup-check or ch02 through ch34")

def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def tally(text):
    a = re.findall(r"NOTEBOOK EXPECTATIONS: (\d+) met, (\d+) mismatched, (\d+) recorded", text)
    b = re.findall(r"OUTCOME TALLY match=(\d+) recorded=(\d+) differs=(\d+) total=(\d+)", text)
    if a:
        return tuple(map(int, a[-1]))
    if b:
        met, recorded, mismatch, total = map(int, b[-1])
        if met + recorded + mismatch == total:
            return met, mismatch, recorded
    return None

def text_output(nb):
    lines = []
    for i, cell in enumerate(nb.cells, 1):
        if cell.cell_type != "code":
            continue
        lines.append(f"\n--- Cell {i}, execution_count={cell.get('execution_count')} ---\n")
        for o in cell.get("outputs", []):
            if o.output_type == "stream":
                lines.append(f"[{o.get('name', 'stream')}] {o.get('text', '')}\n")
            elif o.output_type == "error":
                lines.append("\n".join(o.get("traceback", [])) + "\n")
            else:
                data = o.get("data", {})
                lines.append(str(data.get("text/plain", "")) + "\n")
                if any(k != "text/plain" for k in data):
                    lines.append("[Rich output preserved in notebook]\n")
    return "".join(lines)

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
FAIL_MARKERS = (
    "EXPECT MISMATCH",
    "MISMATCH ",
    "DIFFERS",
    "DIFFERS FROM SPEC",
    "Traceback (most recent call last)",
)

def strip_ansi(text):
    return ANSI_RE.sub("", text or "")

def mismatch_lines(text):
    """Return failing check, mismatch, differs, and traceback/error lines."""
    found = []
    in_traceback = False
    for raw in strip_ansi(text).splitlines():
        line = raw.rstrip()
        stripped = line.strip()
        if not stripped:
            if in_traceback:
                in_traceback = False
            continue
        interesting = any(marker in stripped for marker in FAIL_MARKERS)
        traceback_start = stripped.startswith("Traceback (most recent call last)")
        exception_line = (
            stripped.endswith("Error")
            or "Error:" in stripped
            or "Exception:" in stripped
            or stripped.startswith("AssertionError")
        ) and not stripped.startswith("{") and "CompletedProcess(" not in stripped
        if interesting or traceback_start or exception_line or in_traceback:
            if "CompletedProcess(" in stripped and not interesting:
                continue
            found.append(line)
            in_traceback = traceback_start or in_traceback
            if in_traceback and (stripped.startswith("EXPECT ") or stripped.startswith("OUTCOME ")):
                in_traceback = False
    # Keep order, drop exact duplicates that notebooks print twice (stdout + tally).
    seen = set()
    unique = []
    for line in found:
        key = line.strip()
        if key in seen:
            continue
        seen.add(key)
        unique.append(line)
    return unique

def print_mismatch_report(name, result, cells_text, runner_error=""):
    mismatched = result.get("mismatched")
    status = result.get("status")
    failed = status != "PASS" or (isinstance(mismatched, int) and mismatched > 0)
    if not failed:
        return
    print("=" * 72, flush=True)
    print(f"NOTEBOOK {name} status={status} mismatched={mismatched} execution={result.get('execution')}", flush=True)
    if result.get("error"):
        print(f"ERROR {result['error']}", flush=True)
    lines = mismatch_lines(cells_text)
    if lines:
        print("FAILING CHECK LINES:", flush=True)
        for line in lines:
            print(line, flush=True)
    else:
        print("FAILING CHECK LINES: none extracted; inspect cells.log artifact", flush=True)
    if runner_error:
        print("RUNNER ERROR:", flush=True)
        print(runner_error.rstrip(), flush=True)
    print("=" * 72, flush=True)

def result_for(index, name):
    return dict.fromkeys(FIELDS, "") | {"index": str(index).zfill(3), "notebook": name,
                                        "status": "INCOMPLETE", "execution": "NOT_STARTED",
                                        "commit": os.environ.get("GITHUB_SHA", "")}

def write_result(out, result):
    (out / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")

def execute(name, index):
    if name not in FULL:
        raise ValueError("Invalid notebook name")
    import nbformat
    from nbclient import NotebookClient
    source = (BOOK / (name + ".ipynb")).resolve()
    out = Path("ci-evidence").resolve()
    out.mkdir(exist_ok=True)
    result = result_for(index, name)
    write_result(out, result)
    started = time.monotonic()
    nb = None
    # Private workspace inside runner temp, with an absent book1 path for notebook guards.
    work = Path(tempfile.mkdtemp(prefix="book1-ci-", dir=os.environ.get("RUNNER_TEMP")))
    os.environ["BOOK1_BASE"] = os.environ["BOOK1_ROOT"] = str(work / "book1")
    (out / "environment.json").write_text(json.dumps({
        "runtime": "GitHub Actions Linux, NOT managed Google Colab",
        "python": sys.version, "platform": platform.platform(), "commit": result["commit"],
        "started_utc": datetime.now(timezone.utc).isoformat(), "workspace": str(work),
    }, indent=2), encoding="utf-8")

    def snapshot(**_kwargs):
        if nb is not None:
            nbformat.write(nb, out / "executed.ipynb")
            (out / "cells.log").write_text(text_output(nb), encoding="utf-8")

    try:
        result["sha256"] = sha(source)
        nb = nbformat.read(source, as_version=4)
        for cell in nb.cells:
            if cell.cell_type == "code":
                cell.outputs = []
                cell.execution_count = None
        result["execution"] = "RUNNING"
        write_result(out, result)
        snapshot()
        client = NotebookClient(nb, timeout=19500, kernel_name="book1-ci",
                                force_raise_errors=True, allow_errors=False, skip_cells_with_tag="",
                                resources={"metadata": {"path": str(work)}},
                                on_cell_executed=snapshot)
        client.execute()
        snapshot()
        result["execution"] = "COMPLETED"
    except Exception as exc:
        result["execution"] = "ERROR"
        result["error"] = f"{type(exc).__name__}: {exc}"
        (out / "runner-error.log").write_text(traceback.format_exc(), encoding="utf-8")
    finally:
        snapshot()
        if nb is not None:
            values = tally(text_output(nb))
            if values is not None:
                result["met"], result["mismatched"], result["recorded"] = values
        # Collect the author-generated ZIP unchanged, even when expectations mismatched.
        native = sorted(work.glob("*-evidence.zip"))
        if len(native) == 1 and zipfile.is_zipfile(native[0]):
            shutil.copy2(native[0], out / native[0].name)
            result["native_zip"] = native[0].name
            (out / "native-zip.sha256").write_text(sha(native[0]) + "  " + native[0].name + "\n")
        else:
            for part in ("evidence", "evidence-ui"):
                folder = work / "book1" / part
                if folder.is_dir():
                    shutil.copytree(folder, out / ("partial-" + part), dirs_exist_ok=True)
        if result["execution"] == "ERROR":
            result["status"] = "ERROR"
        elif result["execution"] == "COMPLETED":
            if result["mismatched"] == "":
                result["error"] = "No final notebook expectation tally"
            elif result["mismatched"] > 0:
                result["status"] = "MISMATCH"
            elif result["met"] == 0:
                result["error"] = "No asserted expectations met"
            elif not result["native_zip"]:
                result["error"] = "Native evidence ZIP missing or invalid"
            else:
                result["status"] = "PASS"
        result["seconds"] = round(time.monotonic() - started, 2)
        write_result(out, result)
        print(json.dumps(result, indent=2), flush=True)
        cells_text = ""
        cells_path = out / "cells.log"
        if cells_path.is_file():
            cells_text = cells_path.read_text(encoding="utf-8", errors="replace")
        elif nb is not None:
            cells_text = text_output(nb)
        runner_error = ""
        err_path = out / "runner-error.log"
        if err_path.is_file():
            runner_error = err_path.read_text(encoding="utf-8", errors="replace")
        print_mismatch_report(name, result, cells_text, runner_error)
    return 0 if result["status"] == "PASS" else 1

def collect(suite, chapter):
    expected = plan(suite, chapter)
    incoming = Path("downloaded")
    out = Path("consolidated")
    out.mkdir(exist_ok=True)
    rows = []
    with (out / "combined.log").open("w", encoding="utf-8") as combined:
        for i, name in enumerate(expected, 1):
            index = f"{i:03d}"
            folder = incoming / f"book1-run-{index}"
            result = result_for(i, name)
            file = folder / "result.json"
            if file.exists():
                try:
                    loaded = json.loads(file.read_text(encoding="utf-8"))
                    if loaded["notebook"] != name or loaded["index"] != index or loaded["commit"] != result["commit"]:
                        raise ValueError("Artifact identity does not match expected run")
                    result.update({k: loaded.get(k, "") for k in FIELDS})
                except Exception as exc:
                    result["error"] = str(exc)
            else:
                result["error"] = "No completed result artifact; inspect job logs for setup failure or timeout"
            rows.append(result)
            combined.write("\n" + "=" * 72 + "\n" + json.dumps(result, indent=2) + "\n")
            for log in ("cells.log", "runner-error.log"):
                path = folder / log
                if path.is_file():
                    with path.open(encoding="utf-8", errors="replace") as reader:
                        shutil.copyfileobj(reader, combined)
            if folder.is_dir():
                shutil.copytree(folder, out / "runs" / f"{index}-{name}", dirs_exist_ok=True)
            cells_text = ""
            cells_path = folder / "cells.log"
            if cells_path.is_file():
                cells_text = cells_path.read_text(encoding="utf-8", errors="replace")
            runner_error = ""
            err_path = folder / "runner-error.log"
            if err_path.is_file():
                runner_error = err_path.read_text(encoding="utf-8", errors="replace")
            print_mismatch_report(f"{index}-{name}", result, cells_text, runner_error)
    with (out / "summary.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    (out / "summary.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    passed = sum(r["status"] == "PASS" for r in rows)
    report = f"GitHub Actions (not managed Colab) | {suite} | {passed}/{len(rows)} PASS\n"
    report += "\n".join(f"{r['index']} {r['notebook']} {r['status']} {r['seconds']}s" for r in rows) + "\n"
    (out / "summary.txt").write_text(report, encoding="utf-8")
    print(report, flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write("## Notebook evidence\n\n```text\n" + report + "```\n")
    return 0 if passed == len(rows) else 1

def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--notebook", required=True)
    r.add_argument("--index", required=True, type=int)
    c = sub.add_parser("collect")
    c.add_argument("--suite", required=True, choices=["smoke", "single", "full"])
    c.add_argument("--chapter", default="setup-check")
    args = p.parse_args()
    return execute(args.notebook, args.index) if args.command == "run" else collect(args.suite, args.chapter)

if __name__ == "__main__":
    sys.exit(main())
