"""Healix Chapter 11: the schema-enforced reader (chapter deliverable, part 1).

Reference copy for b1-hx-ch11-ex01 (spec v2), chapter Draft v3 Section 11.5.6.
Withheld from the learner edition until after the exercise. No Spark action and
no Python UDF anywhere in this module: it defines; the application runs.
Chapters 12 and 13 import it (AMB-HX-73).
"""
import re

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

CORRUPT = "_corrupt_record"

VISIT_SCHEMA = StructType([
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("facility_code", StringType(), True),
    StructField("visit_date", DateType(), True),
    StructField("duration_text", StringType(), True),
    StructField("gross_fee", DecimalType(8, 2), True),
    StructField("discount", DecimalType(8, 2), True),
    StructField("payer", StringType(), True),
    StructField("status", StringType(), True),
    StructField(CORRUPT, StringType(), True),
])

READER_OPTIONS = {
    "header": "true",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX",
    "timeZone": "UTC",
    "mode": "PERMISSIVE",
    "enableDateTimeParsingFallback": "false",
    "nullValue": "NULL",
    "emptyValue": "",
    "quote": '"',
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
    "dateFormat": "yyyy-MM-dd",
    "columnNameOfCorruptRecord": CORRUPT,
}

FEE_RE = re.compile(r"-?[0-9]{1,6}(\.[0-9]{1,2})?")
DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def read_visits(spark, path):
    """Define the read with the declared schema and the options. Runs nothing."""
    return spark.read.schema(VISIT_SCHEMA).options(**READER_OPTIONS).csv(path)


def split_visits(parsed):
    """Return (clean, quarantine) from the (cached) parsed DataFrame.

    clean: rows whose corrupt-record column is null, without that column.
    quarantine: rows where it is not null, with only that column (the raw line).
    A reader that cannot quarantine must not pretend that nothing is corrupt.
    """
    if CORRUPT not in parsed.columns:
        raise ValueError("no corrupt-record column")
    clean = parsed.filter(F.col(CORRUPT).isNull()).drop(CORRUPT)
    quarantine = parsed.filter(F.col(CORRUPT).isNotNull()).select(CORRUPT)
    return clean, quarantine


def classify(raw_line):
    """Name the first rule a quarantined raw line breaks (pure Python; AMB-HX-64)."""
    fields = raw_line.split(",")
    if len(fields) != 9:
        return "field_count"
    if not FEE_RE.fullmatch(fields[5]):
        return "gross_fee"
    if not DATE_RE.fullmatch(fields[3]):
        return "visit_date"
    return "unknown"


def count_records(path):
    """Number of newline-terminated lines after the header, counted without Spark (AMB-HX-65)."""
    with open(path, "rb") as fh:
        data = fh.read()
    if not data:
        raise ValueError("file is empty (no header line)")
    if not data.endswith(b"\n"):
        raise ValueError("file does not end with a newline")
    return data.count(b"\n") - 1
