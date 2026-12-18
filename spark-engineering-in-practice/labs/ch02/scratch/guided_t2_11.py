# labs/ch02/scratch/guided_t2_11.py (scratch copy: T2-11: G2 withColumn result not kept)
# Scratch copy of healix_first_app.py for Chapter 2 Part 4 guided practice:
# S8, S9 and S10 deleted (nothing is written); G1-G5 added after S7.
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

OUTPUT_DIR = "output/ch02/appointments_by_facility/"
OUTPUT_DIR_EMPTY = "output/ch02/appointments_by_facility_empty/"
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
    ("A010", "HX-PAR", date(2026, 3, 4), "booked"),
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

    # G1
    appointments.select("appointment_id", (F.col("status") == "cancelled").alias("is_cancelled")).show()

    # G2
    appointments.withColumn(
        "cancelled_flag", F.when(F.col("status") == "cancelled", 1).otherwise(0)
    )
    appointments.show()

    # G3
    g3_df = (
        appointments.groupBy("facility_code")
        .agg(F.sum("cancelled_flag").alias("cancelled_records"))
        .orderBy("facility_code")
    )
    g3_df.show()

    # G4
    appointments.filter(F.col("status") == "cancelled").groupBy("facility_code").count().orderBy(
        "facility_code"
    ).show()

    # G5
    rows = [(r["facility_code"], r["cancelled_records"]) for r in g3_df.collect()]
    assert rows == [("HX-BLK", 0), ("HX-CBD", 1), ("HX-PAR", 0)]
    assert sum(n for _, n in rows) == appointments.filter(F.col("status") == "cancelled").count()  # 1
    print("GUIDED OK (cancelled)")
finally:
    spark.stop()
