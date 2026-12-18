"""T21, T22: jobs.hourly.run end to end into tmp_path (Section 32.5.7). run returns four values (RA-11)."""
import dataclasses
import hashlib

import pytest
from healix_expected import B_SHA, C_SHA, CONF
from healix_pipeline.config import load_config
from healix_pipeline.jobs import hourly

pytestmark = pytest.mark.spark

B_HOURS = {"2026-04-07 17:00": 2, "2026-04-07 18:00": 62, "2026-04-07 19:00": 65, "2026-04-07 20:00": 66,
           "2026-04-07 21:00": 66, "2026-04-07 22:00": 63, "2026-04-07 23:00": 64, "2026-04-08 00:00": 64,
           "2026-04-08 01:00": 20}


def as_dicts(spark, out, collected):
    names = spark.read.parquet(str(out / "hourly_status_counts")).columns   # the table's column names, in order
    assert all(len(t) == len(names) for t in collected)
    return [dict(zip(names, t)) for t in collected]


def totals(rows, key):
    out = {}
    for r in rows:
        out[r[key]] = out.get(r[key], 0) + r["events"]
    return out


def test_run_b(spark, tmp_path):
    out = tmp_path / "b"
    cfg = dataclasses.replace(load_config(CONF, "test", environ={}), output_dir=str(out))
    collected, sha, rows, events_sum = hourly.run(spark, cfg)
    assert (rows, events_sum) == (96, 472)
    table = as_dicts(spark, out, collected)
    assert (len(table), sum(r["events"] for r in table)) == (rows, events_sum)
    assert totals(table, "hour_local") == B_HOURS
    assert totals(table, "facility_code") == {"HX-BLK": 156, "HX-CBD": 158, "HX-PAR": 158}
    assert sha == B_SHA
    assert hashlib.sha256((out / "run-manifest.json").read_bytes()).hexdigest() == sha


def test_run_c(spark, tmp_path):
    out = tmp_path / "c"
    cfg = dataclasses.replace(load_config(CONF, "test", environ={"HEALIX_CLINICS": "HX-CBD"}), output_dir=str(out))
    collected, sha, rows, events_sum = hourly.run(spark, cfg)
    assert (rows, events_sum) == (31, 158)
    table = as_dicts(spark, out, collected)
    assert (len(table), sum(r["events"] for r in table)) == (rows, events_sum)
    assert totals(table, "facility_code") == {"HX-CBD": 158}
    assert sha == C_SHA
    assert hashlib.sha256((out / "run-manifest.json").read_bytes()).hexdigest() == sha
