"""Fixtures and the report header of the Chapter 32 suite (Sections 32.5.3 and 32.5.4).

pyspark and healix_pipeline are imported only inside fixtures and hooks, never at the top (RA-7)."""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest


def utc(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("PYSPARK_PYTHON", sys.executable)
        s = (SparkSession.builder.master("local[2]").appName("healix-tests")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.adaptive.enabled", "false").getOrCreate())
        yield s
        s.stop()


@pytest.fixture
def events(spark):
    from healix_pipeline.contract import EVENT_SCHEMA

    def make(rows):
        return spark.createDataFrame(
            [(e, "A" + e[1:], f, s, utc(t), int(e[-4:]), utc(m)) for (e, f, s, t, m) in rows], EVENT_SCHEMA)
    return make


def pytest_report_header(config):
    import healix_pipeline
    from importlib.metadata import version
    return f"healix-pipeline {version('healix-pipeline')} from {Path(healix_pipeline.__file__).parent}"
