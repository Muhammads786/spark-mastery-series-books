"""Chapter 34 reference tests (the reference suite r01-r10 of the specification). Hand-made rows; the module object is
used for every call (import capstone; capstone.latest(...)) so that a replaced function is the one tested (RA-8)."""
import datetime as dt
import os
import pathlib
import sys
from decimal import Decimal

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import capstone  # noqa: E402

FAC_ROWS = [("HX-BLK", "Healix Blacktown Clinic", "Australia/Sydney"), ("HX-BNE", "Healix Brisbane Clinic", "Australia/Brisbane"),
            ("HX-CBD", "Healix City Clinic", "Australia/Sydney"), ("HX-PAR", "Healix Parramatta Clinic", "Australia/Sydney")]
FAC_SCHEMA = "facility_code string, facility_name string, timezone string"
GOOD = "A1,P1,HX-CBD,2026-03-30T01:00:00Z,booked,100001,2026-03-29T14:00:00Z"


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("ch34-tests").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def facilities(spark):
    return spark.createDataFrame(FAC_ROWS, FAC_SCHEMA)


def lines_df(spark, texts, name="extract-t.csv"):
    return spark.createDataFrame([(name, n, t) for n, t in enumerate(texts, start=2)], capstone.LINES)


def test_r01_six_reasons_in_order(spark, facilities):
    bad = ["A1,P1,HX-CBD,2026-03-30T01:00:00Z,booked,100001",                                   # 6 fields: columns
           ",P1,HX-CBD,2026-03-30T01:00:00Z,booked,100001,2026-03-29T14:00:00Z",                 # id
           "A1,P1,HX-ZZZ,2026-03-30T01:00:00Z,booked,100001,2026-03-29T14:00:00Z",              # facility
           "A1,P1,HX-CBD,30/03/2026 01:00,booked,100001,2026-03-29T14:00:00Z",                  # timestamp
           "A1,P1,HX-CBD,2026-03-30T01:00:00Z,noshow,100001,2026-03-29T14:00:00Z",              # status
           "A1,P1,HX-CBD,2026-03-30T01:00:00Z,booked,10O001,2026-03-29T14:00:00Z",              # sequence
           ",P1,HX-ZZZ,bad,noshow,x,y"]                                                          # 7 fields; id wins over the rest
    valid, quarantine = capstone.validate(lines_df(spark, bad + [GOOD]), facilities)
    got = [r["reason"] for r in quarantine.orderBy("line").collect()]
    assert got == ["columns", "id", "facility", "timestamp", "status", "sequence", "id"]
    assert valid.count() == 1


def test_r02_line_numbers_start_at_two(spark, tmp_path):
    p = tmp_path / "extract-x.csv"
    p.write_text("header\nfirst\nsecond\n", encoding="utf-8", newline="")
    rows = capstone.read_lines(spark, [str(p)]).orderBy("line").collect()
    assert [(r["file"], r["line"], r["text"]) for r in rows] == [("extract-x.csv", 2, "first"), ("extract-x.csv", 3, "second")]


def test_r03_duplicate_counted_once(spark, facilities):
    resent = "A1,P1,HX-CBD,2026-03-30T01:00:00Z,booked,100001,2026-03-31T14:00:00Z"   # same version, later extracted_at_utc
    valid, _ = capstone.validate(lines_df(spark, [GOOD, resent]), facilities)
    assert capstone.contradiction(valid) is None
    assert valid.count() - capstone.versions_of(valid).count() == 1


def test_r04_contradiction_gives_the_failure_line(spark, facilities):
    other = "A1,P1,HX-CBD,2026-03-30T01:00:00Z,attended,100001,2026-03-31T14:00:00Z"
    valid, _ = capstone.validate(lines_df(spark, [GOOD, other]), facilities)
    assert capstone.contradiction(valid) == ("CONTRACT FAILED: extract-t.csv:3 A1 sequence 100001 differs in [status] "
                                             "from extract-t.csv:2")


def versions(spark, rows):
    return spark.createDataFrame(rows, "appointment_id string, source_sequence long, status string, extracted_at_utc timestamp")


def test_r05_latest_keeps_the_higher_sequence(spark):
    v = versions(spark, [("A1", 100001, "booked", dt.datetime(2026, 4, 3, 14)), ("A1", 200001, "attended", dt.datetime(2026, 4, 2, 14))])
    got = capstone.latest(v).collect()
    assert [(r["source_sequence"], r["status"]) for r in got] == [(200001, "attended")]


def probe(spark, facilities, fac, text):
    df = spark.createDataFrame([("T", fac, text)], "appointment_id string, facility_code string, scheduled_start_utc string")
    df = df.withColumn("scheduled_start_utc", df["scheduled_start_utc"].cast("timestamp"))
    return capstone.local_dates(df, facilities).collect()[0]["local_date"]


def test_r06_utc_morning_is_the_clinics_local_day(spark, facilities):
    assert probe(spark, facilities, "HX-CBD", "2026-03-29T21:00:00Z") == dt.date(2026, 3, 30)


def test_r07_brisbane_is_not_sydney(spark, facilities):
    assert probe(spark, facilities, "HX-BNE", "2026-03-30T13:30:00Z") == dt.date(2026, 3, 30)


def summary_inputs(spark, rows):
    return spark.createDataFrame(rows, "local_date date, facility_code string, status string, patient_id string")


def test_r08_the_grid_has_140_rows(spark, facilities):
    empty = summary_inputs(spark, [])
    weekly, clinic = capstone.summarise(spark, empty, facilities, dt.date(2026, 3, 30))
    assert weekly.count() == 140 and clinic.count() == 4
    assert weekly.agg({"appointments": "sum"}).collect()[0][0] == 0


def test_r09_rate_is_a_decimal_half_up(spark, facilities):
    d = dt.date(2026, 3, 30)
    rows = [(d, "HX-BLK", "attended", "P%d" % i) for i in range(26)] + [(d, "HX-BLK", "did_not_attend", "Q%d" % i) for i in range(6)]
    _, clinic = capstone.summarise(spark, summary_inputs(spark, rows), facilities, d)
    by = {r["facility_code"]: r["dna_rate_pct"] for r in clinic.collect()}
    assert by["HX-BLK"] == Decimal("18.8") and by["HX-CBD"] is None
    assert dict(clinic.dtypes)["dna_rate_pct"] == "decimal(4,1)"


def test_r10_manifest_bytes():
    m = {"b": 1, "a": {"z": [1, 2], "y": "x"}}
    assert capstone.manifest_bytes(m) == b'{"a":{"y":"x","z":[1,2]},"b":1}\n'
