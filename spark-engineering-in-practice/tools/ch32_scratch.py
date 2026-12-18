"""Chapter 32 scratch copies (Section 32.6 and the exercises): copy the suite to labs/ch32-scratch/<variant>,
apply exact-once replacements, print the unified diff and every file's SHA-256, and write a scratch copy of the
verifier whose SUITE names the scratch folder. The verified suite and the verified verifier are never edited.
    python tools/ch32_scratch.py <variant>
"""
import difflib
import hashlib
import os
import shutil
import sys

SUITE = "labs/ch32"
VERIFY = "labs/ch32/verify_tests.py"
EX02 = "labs/ch32/ex02/tests"
T03_CLEAR = "def test_cli_check_config(monkeypatch, capsys):\n    clear_healix(monkeypatch)\n"
T21_TMP = ('    out = tmp_path / "b"\n'
           '    cfg = dataclasses.replace(load_config(CONF, "test", environ={}), output_dir=str(out))\n')
T21_PROFILE = ('    cfg = load_config(CONF, "test", environ={})\n'
               '    out = type(tmp_path)(cfg.output_dir)\n')
T25_STRONG = """    got = first_delivery(df).select("event_id", F.date_format("emitted_at_utc", "HH:mm").alias("t")).collect()
    assert sorted(tuple(r) for r in got) == [("E32-0001", "08:11"), ("E32-0002", "08:21"), ("E32-0003", "08:31")]
"""
T25_COUNT = "    assert first_delivery(df).count() == 3\n"
T26_WEAK = """    got = labelled(hourly_counts(events(HB)))
    assert len(got) == 3 and sum(r[3] for r in got) == 4
"""
T26_NAIVE = """    got = hourly_counts(events(HB)).select("hour_start_utc", "facility_code", "status", "events").collect()
    assert sorted(tuple(r) for r in got) == [
        (datetime(2026, 4, 7, 7, 0), "HX-BLK", "attended", 1),
        (datetime(2026, 4, 7, 8, 0), "HX-BLK", "attended", 2),
        (datetime(2026, 4, 7, 8, 0), "HX-PAR", "cancelled", 1)]
"""
IMPORT_LINE = "import pytest\n"
T = "tests/test_transforms.py"

# variant: (base, edits). base "ref" is the verified suite; "ex02" is the suite with ex02's two starter files.
# edits: (path, old, new) exact-once replacement; (path, None, "@src") copy; (path, "RENAME", new path).
VARIANTS = {
    "3a": ("ref", [("tests/conftest.py", '.replace(tzinfo=timezone.utc)', '')]),
    "3b": ("ref", [("tests/test_job.py", "pytestmark = pytest.mark.spark\n", "")]),
    "3c": ("ref", [("tests/test_job.py", "pytestmark = pytest.mark.spark\n", "pytestmark = pytest.mark.sprak\n")]),
    "3e": ("ref", [(T, "RENAME", "tests/check_transforms.py")]),
    "n1": ("ref", [(T, T25_STRONG, T25_COUNT)]),
    "n2": ("ref", [("tests/test_job.py", T21_TMP, T21_PROFILE)]),
    "n3": ("ref", [("tests/test_cli.py", T03_CLEAR, "def test_cli_check_config(monkeypatch, capsys):\n")]),
    "ex02-starter": ("ex02", []),
    "ex02-n1": ("ex02", [(T, T25_COUNT, T25_STRONG), (T, IMPORT_LINE, IMPORT_LINE + "from pyspark.sql import functions as F\n")]),
    "ex02-n2": ("ex02", [(T, T26_WEAK, T26_NAIVE), (T, IMPORT_LINE, "from datetime import datetime\n\n" + IMPORT_LINE)]),
    "ex02-n3": ("ex02", [("tests/check_transforms.py", None, "@" + SUITE + "/" + T)]),
}
IGNORE = shutil.ignore_patterns("ex02", "verify_tests.py", "__pycache__", "*.pyc", ".pytest_cache")


def sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def replace_once(path, old, new):
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    n = text.count(old)
    if n != 1:
        raise SystemExit("SCRATCH STOP: %s: expected exactly one match, found %d" % (path, n))
    new_text = text.replace(old, new)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(new_text)
    sys.stdout.writelines(difflib.unified_diff(text.splitlines(True), new_text.splitlines(True), path, path + " (scratch)"))


def main(v):
    if v not in VARIANTS:
        raise SystemExit("usage: python tools/ch32_scratch.py {%s}" % ",".join(VARIANTS))
    base, edits = VARIANTS[v]
    dst = "labs/ch32-scratch/%s" % v
    if os.path.isdir(dst):
        shutil.rmtree(dst)
    shutil.copytree(SUITE, dst, ignore=IGNORE)
    if base == "ex02":
        for name in sorted(os.listdir(EX02)):
            shutil.copyfile(os.path.join(EX02, name), os.path.join(dst, "tests", name))
            print("copied %s/%s over %s/tests/%s" % (EX02, name, dst, name))
    for rel, old, new in edits:
        path = os.path.join(dst, rel)
        if old is None:
            shutil.copyfile(new[1:], path)
            print("copied %s to %s" % (new[1:], path))
        elif old == "RENAME":
            os.rename(path, os.path.join(dst, new))
            print("renamed %s to %s" % (path, os.path.join(dst, new)))
        else:
            replace_once(path, old, new)
    out = os.path.join(dst, "verify_tests.py")
    shutil.copyfile(VERIFY, out)
    replace_once(out, 'SUITE = pathlib.Path("labs/ch32")', 'SUITE = pathlib.Path("%s")' % dst)
    for root, dirs, files in os.walk(dst):
        dirs[:] = sorted(d for d in dirs if d != "__pycache__")
        for f in sorted(files):
            p = os.path.join(root, f)
            print("SCRATCH %s sha256 %s" % (p, sha(p)))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
