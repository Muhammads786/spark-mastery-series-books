"""T25-T28: first_delivery and hourly_counts on hand-made rows with aware UTC times (Section 32.3)."""
import pytest
from healix_pipeline.transforms import first_delivery, hourly_counts
from pyspark.sql import functions as F

pytestmark = pytest.mark.spark

D = "2026-04-07T"
FD = [("E32-0001", "HX-BLK", "attended", D + "08:10:00Z", D + "08:11:00Z"),
      ("E32-0001", "HX-BLK", "attended", D + "08:10:00Z", D + "08:40:00Z"),
      ("E32-0002", "HX-CBD", "cancelled", D + "08:20:00Z", D + "09:05:00Z"),
      ("E32-0002", "HX-CBD", "cancelled", D + "08:20:00Z", D + "08:21:00Z"),
      ("E32-0002", "HX-CBD", "cancelled", D + "08:20:00Z", D + "10:00:00Z"),
      ("E32-0003", "HX-PAR", "rescheduled", D + "08:30:00Z", D + "08:31:00Z")]
HB = [("E32-0011", "HX-BLK", "attended", D + "07:59:59Z", D + "08:05:00Z"),
      ("E32-0012", "HX-BLK", "attended", D + "08:00:00Z", D + "08:05:00Z"),
      ("E32-0013", "HX-BLK", "attended", D + "08:59:59Z", D + "09:05:00Z"),
      ("E32-0014", "HX-PAR", "cancelled", D + "08:30:00Z", D + "09:05:00Z")]
LD = [("E32-0021", "HX-CBD", "rescheduled", D + "13:59:59Z", D + "14:05:00Z"),
      ("E32-0022", "HX-CBD", "rescheduled", D + "14:00:00Z", D + "14:05:00Z")]


def labelled(df):
    return sorted(tuple(r) for r in df.select("hour_local", "facility_code", "status", "events").collect())


def test_first_delivery_keeps_earliest(events):
    df = events(FD)
    got = first_delivery(df).select("event_id", F.date_format("emitted_at_utc", "HH:mm").alias("t")).collect()
    assert sorted(tuple(r) for r in got) == [("E32-0001", "08:11"), ("E32-0002", "08:21"), ("E32-0003", "08:31")]


def test_hourly_counts_hour_boundary(events):
    assert labelled(hourly_counts(events(HB))) == [
        ("2026-04-07 17:00", "HX-BLK", "attended", 1),
        ("2026-04-07 18:00", "HX-BLK", "attended", 2),
        ("2026-04-07 18:00", "HX-PAR", "cancelled", 1)]


def test_hourly_counts_local_date(events):
    assert labelled(hourly_counts(events(LD))) == [
        ("2026-04-07 23:00", "HX-CBD", "rescheduled", 1),
        ("2026-04-08 00:00", "HX-CBD", "rescheduled", 1)]


def test_hourly_counts_schema(events):
    fields = [(f.name, f.dataType.simpleString()) for f in hourly_counts(events(HB)).schema.fields]
    assert fields == [("hour_start_utc", "timestamp"), ("hour_local", "string"), ("facility_code", "string"),
                      ("status", "string"), ("events", "bigint")]
