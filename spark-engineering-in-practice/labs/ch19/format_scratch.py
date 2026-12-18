"""Chapter 19 Section 19.6 3a, 3b, 3e and 3f (scratch script; recorded, not part of the accepted application).

3a  inferSchema on the normal extract: printSchema (recorded; the chapter's prediction is compared).
3b  the normal run's included output written as CSV (header), JSON and Parquet under output/ch19/scratch/3b/,
    each read back with no schema (CSV: header=true only) and printSchema; du -sb of the three (recorded).
3e  gzip -k a copy of appointments.csv into output/ch19/scratch/; with spark.sql.files.maxPartitionBytes=16384,
    read the plain and the .gz file with RAW_SCHEMA: rdd.getNumPartitions() (recorded) and count.
3f  spark.read.parquet(output/ch19/normal/included).select("status").groupBy("status").count().explain():
    the FileScan parquet ReadSchema (recorded).
Run after a normal run of labs/ch19/healix_validate.py. Prints FORMAT SCRATCH AS PREDICTED (exit 0) when the
predicted types, column sets and counts hold; partition counts and sizes are printed, never asserted.
"""
import contextlib
import io
import os
import shutil
import subprocess
import sys

sys.path.insert(1, os.path.abspath("labs/ch19"))
from validate import RAW_SCHEMA, READER_OPTIONS  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402

NORMAL = os.path.join("data", "healix", "ch19", "appointments.csv")
INCLUDED = os.path.join("output", "ch19", "normal", "included")
SCRATCH = os.path.join("output", "ch19", "scratch")
S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
      "status:string,extracted_at_utc:timestamp,care_request_id:string,rescheduled_from_appointment_id:string>")


def types(df):
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def main():
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch19-format-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    bad = []
    try:
        # 3a ---------------------------------------------------------------------------
        guess = spark.read.option("header", True).option("inferSchema", True).csv(NORMAL)
        print("3a inferSchema printSchema:")
        guess.printSchema()
        t = types(guess)
        nn = guess.filter(guess["rescheduled_from_appointment_id"].isNotNull()).count()
        print("3a rescheduled_from_appointment_id non-null rows: %d" % nn)
        print("3a corrupt-record column present: %s" % ("_corrupt_record" in t))
        if not (t.get("scheduled_start_utc") == "string" and t.get("extracted_at_utc") == "timestamp"
                and t.get("rescheduled_from_appointment_id") == "string" and nn == 0 and "_corrupt_record" not in t):
            bad.append("3a")

        # 3b ---------------------------------------------------------------------------
        inc = spark.read.parquet(INCLUDED)
        base = os.path.join(SCRATCH, "3b")
        shutil.rmtree(base, ignore_errors=True)
        inc.write.option("header", True).csv(os.path.join(base, "csv"))
        inc.write.json(os.path.join(base, "json"))
        inc.write.parquet(os.path.join(base, "parquet"))
        backs = {"csv": spark.read.option("header", True).csv(os.path.join(base, "csv")),
                 "json": spark.read.json(os.path.join(base, "json")),
                 "parquet": spark.read.parquet(os.path.join(base, "parquet"))}
        for k, df in backs.items():
            print("3b %s read back printSchema (rows=%d):" % (k, df.count()))
            df.printSchema()
        csv_t, json_t = types(backs["csv"]), types(backs["json"])
        json_cols = list(json_t)
        print("3b json columns in order: %s" % ", ".join(json_cols))
        print("3b parquet simpleString: %s" % backs["parquet"].schema.simpleString())
        du = subprocess.run(["du", "-sb", os.path.join(base, "csv"), os.path.join(base, "json"),
                             os.path.join(base, "parquet")], text=True, capture_output=True)
        print("3b du -sb (recorded, not compared):")
        sys.stdout.write(du.stdout)
        if not (len(csv_t) == 8 and set(csv_t.values()) == {"string"}):
            bad.append("3b csv")
        if not (len(json_cols) == 7 and json_cols == sorted(json_cols)
                and "rescheduled_from_appointment_id" not in json_cols
                and json_t.get("scheduled_start_utc") == "string" and json_t.get("extracted_at_utc") == "string"):
            bad.append("3b json")
        if backs["parquet"].schema.simpleString() != S1:
            bad.append("3b parquet")

        # 3e ---------------------------------------------------------------------------
        os.makedirs(SCRATCH, exist_ok=True)
        plain = os.path.join(SCRATCH, "appointments.csv")
        shutil.copy(NORMAL, plain)
        if os.path.exists(plain + ".gz"):
            os.remove(plain + ".gz")
        subprocess.run(["gzip", "-k", plain], check=True)
        spark.conf.set("spark.sql.files.maxPartitionBytes", "16384")
        counts = {}
        for name, p in (("plain", plain), ("gzip", plain + ".gz")):
            df = spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(p)
            parts = df.rdd.getNumPartitions()
            counts[name] = df.count()
            print("3e %s %s bytes=%d read partitions=%d (recorded) records=%d"
                  % (name, p, os.path.getsize(p), parts, counts[name]))
        spark.conf.unset("spark.sql.files.maxPartitionBytes")
        if counts != {"plain": 1000, "gzip": 1000}:
            bad.append("3e counts")

        # 3f ---------------------------------------------------------------------------
        q = spark.read.parquet(INCLUDED).select("status").groupBy("status").count()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            q.explain()
        plan = buf.getvalue()
        print("3f explain():")
        sys.stdout.write(plan)
        rs = [ln.strip() for ln in plan.splitlines() if "ReadSchema" in ln]
        print("3f ReadSchema: %s" % ("; ".join(r[r.index("ReadSchema"):] for r in rs) or "-"))
        if not any("ReadSchema: struct<status:string>" in r for r in rs):
            bad.append("3f")
    finally:
        spark.stop()
    if bad:
        print("FORMAT SCRATCH DIFFERS: %s" % ", ".join(bad))
        return 1
    print("FORMAT SCRATCH AS PREDICTED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
