"""Tests that need no Spark session and no cloud account: they check the job file itself."""
import ast
import pathlib

JOB = pathlib.Path(__file__).resolve().parents[1] / "src" / "healix_job.py"
TREE = ast.parse(JOB.read_text(encoding="utf-8"))


def constant(name):
    for node in TREE.body:
        if isinstance(node, ast.Assign) and node.targets[0].id == name:
            return ast.literal_eval(node.value)
    raise AssertionError("constant not found: " + name)


def function(name):
    """Compile one pure function out of the job file, so the test does not import pyspark."""
    import argparse
    import datetime as dt
    import hashlib
    scope = {"argparse": argparse, "dt": dt, "hashlib": hashlib}
    node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(JOB), "exec"), scope)
    return scope[name]


def test_status_list_is_complete():
    assert constant("STATUSES") == ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]


def test_reason_order_is_fixed():
    assert constant("REASONS") == ["columns", "id", "facility", "timestamp", "status", "sequence"]


def test_canonical_text_sorts_rows_and_writes_empty_for_null():
    text = function("canonical_text")("a,b", [("y", None), ("x", 1)], lambda r: r[0])
    assert text == "a,b\nx,1\ny,\n"


def test_week_start_must_be_a_monday():
    import argparse
    import pytest
    monday = function("monday")
    assert monday("2026-03-30").isoformat() == "2026-03-30"
    with pytest.raises(argparse.ArgumentTypeError):
        monday("2026-03-31")
