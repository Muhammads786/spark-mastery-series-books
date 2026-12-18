# labs/ch02/scratch/p3_a010_blk.py (scratch copy: Part 3 item 1 / ex01 negative: A010 moved to HX-BLK; own scratch output root)
# Chapter 2: appointment records by facility (b1-hx-ch02-ex01 spec v2.1).
# Run from the workspace root:
#   python labs/ch02/healix_first_app.py            normal run (10 inline rows)
#   python labs/ch02/healix_first_app.py --empty    empty-input verification run
# Synthetic data only; not clinically validated.

# S1 Imports and constants
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

OUTPUT_DIR = "output/ch02/scratch/a010-blk/appointments_by_facility/"
OUTPUT_DIR_EMPTY = "output/ch02/scratch/a010-blk/appointments_by_facility_empty/"
WRITE_MODE = "overwrite"
EXPECTED_NORMAL = [("HX-BLK", 2), ("HX-CBD", 3), ("HX-PAR", 5)]
USAGE = f"usage: python {sys.argv[0]} [--empty]"

# S2 Argument handling (before Spark starts)
args = sys.argv[1:]
if args == []:
    mode = "normal"
elif args == ["--empty"]:
    mode = "empty"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
output_dir = OUTPUT_DIR if mode == "normal" else OUTPUT_DIR_EMPTY

# S3 Schema
schema = StructType([
    StructField("appointment_id", StringType(), nullable=False),
    StructField("facility_code", StringType(), nullable=False),
    StructField("scheduled_date", DateType(), nullable=True),
    StructField("status", StringType(), nullable=True),
])
read_schema = StructType([
    StructField("facility_code", StringType(), nullable=True),
    StructField("appointment_records", LongType(), nullable=True),
])

# S4 Data
rows = [
    ("A001", "HX-PAR", date(2026, 3, 2), "attended"),
    ("A002", "HX-PAR", date(2026, 3, 2), "did_not_attend"),
    ("A003", "HX-BLK", date(2026, 3, 2), "attended"),
    ("A004", "HX-CBD", date(2026, 3, 3), "cancelled"),
    ("A005", "HX-PAR", date(2026, 3, 3), "attended"),
    ("A006", "HX-BLK", date(2026, 3, 3), "booked"),
    ("A007", "HX-CBD", date(2026, 3, 3), "attended"),
    ("A008", "HX-PAR", date(2026, 3, 4), "rescheduled"),
    ("A009", "HX-CBD", date(2026, 3, 4), "attended"),
    ("A010", "HX-BLK", date(2026, 3, 4), "booked"),
]
if mode == "empty":
    rows = []

# S5 Session
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("healix-ch02-first-app")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
try:
    # S6 Inspect
    appointments = spark.createDataFrame(rows, schema)
    appointments.printSchema()
    appointments.show(truncate=False)
    input_rows = appointments.count()
    print(f"input rows: {input_rows}")

    # S7 Answer
    answer = (
        appointments.groupBy("facility_code")
        .agg(F.count("*").alias("appointment_records"))
        .orderBy("facility_code")
    )
    answer.show()

    # S8 Save
    answer.write.mode(WRITE_MODE).option("header", "true").csv(output_dir)

    # S9 Read back
    read_back = (
        spark.read.option("header", "true").schema(read_schema).csv(output_dir)
        .orderBy("facility_code")
    )
    read_back.show()

    # S10 Verify
    answer_rows = [(r["facility_code"], r["appointment_records"]) for r in answer.collect()]
    read_rows = [(r["facility_code"], r["appointment_records"]) for r in read_back.collect()]
    total = answer.agg(F.coalesce(F.sum("appointment_records"), F.lit(0)).alias("t")).collect()[0]["t"]
    read_total = read_back.agg(F.coalesce(F.sum("appointment_records"), F.lit(0)).alias("t")).collect()[0]["t"]
    if mode == "normal":
        assert answer_rows == EXPECTED_NORMAL, f"V1 FAILED: {answer_rows} != {EXPECTED_NORMAL}"
        assert total == input_rows == 10, f"V2 FAILED: total {total}, input rows {input_rows}"
        assert read_rows == answer_rows, f"V3 FAILED: read-back {read_rows} != answer {answer_rows}"
        assert read_total == 10, f"V4 FAILED: read-back total {read_total}"
        print("VERIFY OK (normal)")
    else:
        assert input_rows == 0 and answer_rows == [], f"E1 FAILED: input {input_rows}, answer {answer_rows}"
        assert total == 0 == input_rows, f"E2 FAILED: total {total}, input rows {input_rows}"
        assert Path(output_dir).is_dir(), f"E3 FAILED: {output_dir} does not exist"
        assert read_rows == [] and read_total == 0, f"E3 FAILED: read-back {read_rows}, total {read_total}"
        print("VERIFY OK (empty)")
finally:
    spark.stop()
