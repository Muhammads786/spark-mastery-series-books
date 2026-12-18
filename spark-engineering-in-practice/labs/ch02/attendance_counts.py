# labs/ch02/attendance_counts.py
# Reference solution, b1-hx-ch02-ex02 spec v2.1: attendance counts by facility.
# Run from the workspace root:
#   python labs/ch02/attendance_counts.py              base run (10 inline rows)
#   python labs/ch02/attendance_counts.py --mutation   same rows with A003 status -> booked
# Counts only: no non-attendance rate or ranking is produced (CH2-07).
# Exit 0 = all checks pass; 1 = a check failed; 2 = usage error (Spark not started).

import sys
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType

USAGE = f"usage: python {sys.argv[0]} [--mutation]"

BASE_ROWS = [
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

EXPECTED = {
    "base": {
        "a": [
            ("HX-BLK", "attended", 1), ("HX-BLK", "booked", 1),
            ("HX-CBD", "attended", 2), ("HX-CBD", "cancelled", 1),
            ("HX-PAR", "attended", 2), ("HX-PAR", "booked", 1),
            ("HX-PAR", "did_not_attend", 1), ("HX-PAR", "rescheduled", 1),
        ],
        "b": [("HX-BLK", 1), ("HX-CBD", 2), ("HX-PAR", 2)],
    },
    "mutation": {
        "a": [
            ("HX-BLK", "booked", 2),
            ("HX-CBD", "attended", 2), ("HX-CBD", "cancelled", 1),
            ("HX-PAR", "attended", 2), ("HX-PAR", "booked", 1),
            ("HX-PAR", "did_not_attend", 1), ("HX-PAR", "rescheduled", 1),
        ],
        "b": [("HX-BLK", 0), ("HX-CBD", 2), ("HX-PAR", 2)],
    },
}

args = sys.argv[1:]
if args == []:
    mode = "base"
elif args == ["--mutation"]:
    mode = "mutation"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)

rows = list(BASE_ROWS)
if mode == "mutation":
    # The mutated input: A003's status changed to booked; every other field unchanged.
    rows = [(i, f, d, "booked" if i == "A003" else s) for (i, f, d, s) in rows]

schema = StructType([
    StructField("appointment_id", StringType(), nullable=False),
    StructField("facility_code", StringType(), nullable=False),
    StructField("scheduled_date", DateType(), nullable=True),
    StructField("status", StringType(), nullable=True),
])

spark = (
    SparkSession.builder.master("local[2]").appName("healix-ch02-attendance-counts")
    .config("spark.ui.enabled", "false").getOrCreate()
)
failed = []
try:
    print(f"mode: {mode}")
    appointments = spark.createDataFrame(rows, schema)
    input_rows = appointments.count()
    print(f"input rows: {input_rows}")

    # (a) records per (facility_code, status)
    a_df = (
        appointments.groupBy("facility_code", "status")
        .agg(F.count("*").alias("n"))
        .orderBy("facility_code", "status")
    )
    a_df.show(truncate=False)

    # (b) attended records per facility: a conditional aggregate keeps every facility
    b_df = (
        appointments.groupBy("facility_code")
        .agg(F.sum(F.when(F.col("status") == "attended", 1).otherwise(0)).cast("long").alias("attended"))
        .orderBy("facility_code")
    )
    b_df.show(truncate=False)

    a_rows = [(r["facility_code"], r["status"], r["n"]) for r in a_df.collect()]
    b_rows = [(r["facility_code"], r["attended"]) for r in b_df.collect()]
    attended_rows = appointments.filter(F.col("status") == "attended").count()
    b_type = dict(b_df.dtypes)["attended"]

    checks = [
        ("A1", a_rows == EXPECTED[mode]["a"], f"(a) rows {a_rows}"),
        ("A2", sum(n for *_, n in a_rows) == input_rows == 10, f"(a) sum {sum(n for *_, n in a_rows)}"),
        ("B1", b_rows == EXPECTED[mode]["b"], f"(b) rows {b_rows}"),
        ("B2", len(b_rows) == 3 and b_type == "bigint" and all(n is not None for _, n in b_rows),
         f"(b) {len(b_rows)} rows, attended type {b_type}"),
        ("B3", sum(n for _, n in b_rows) == attended_rows, f"(b) sum {sum(n for _, n in b_rows)} vs attended rows {attended_rows}"),
    ]
    for cid, ok, detail in checks:
        print(f"CHECK {cid} PASS" if ok else f"CHECK {cid} FAIL: {detail}")
        if not ok:
            failed.append(cid)
    print(f"(a) sum = {sum(n for *_, n in a_rows)}; (b) sum = {sum(n for _, n in b_rows)}")
    print("VERIFY OK (%s)" % mode if not failed else "VERIFY FAILED: " + ", ".join(failed))
finally:
    spark.stop()
sys.exit(1 if failed else 0)
