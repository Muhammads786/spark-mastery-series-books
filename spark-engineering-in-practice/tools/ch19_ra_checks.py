"""Chapter 19 runtime assumptions RA-1, RA-2, RA-3, RA-4, RA-6, RA-7 and RA-9 (recorded, not asserted).

RA-5 is the Section 19.6 / exercise runs; RA-8 is 3e (labs/ch19/format_scratch.py). Run after a normal run of
labs/ch19/healix_validate.py (RA-7 reads output/ch19/normal/included). Small inputs are written under
output/ch19/scratch/ra/. A9's and A2's formatted plans are written to labs/ch19/scratch/ra/.
Every line is an observation; exit 0 unless the script itself cannot run.
"""
import contextlib
import io
import os
import re
import shutil
import sys

sys.path.insert(1, os.path.abspath("labs/ch19"))
from validate import FIELDS, RAW_SCHEMA, READER_OPTIONS, split_records  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

RA = os.path.join("output", "ch19", "scratch", "ra")
PLANS = os.path.join("labs", "ch19", "scratch", "ra")
TS = "yyyy-MM-dd'T'HH:mm:ssX"
HEADER = ",".join(FIELDS)


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def state(exc):
    try:
        return exc.getSqlState()
    except Exception:
        return "-"


def plan_of(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    return buf.getvalue()


def main():
    shutil.rmtree(RA, ignore_errors=True)
    os.makedirs(RA)
    os.makedirs(PLANS, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch19-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        # RA-1 reading -------------------------------------------------------------------
        p = os.path.join(RA, "ra1.csv")
        with open(p, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("a,b,c,d,e,f,g,h\n")  # a header that is not the agreed one
            fh.write("A1,P1,HX-BLK,2026-03-02T01:15:00Z,booked,2026-03-05T14:00:00Z,CR1\n")           # 7 fields
            fh.write("A2,P2,HX-BLK,2026-03-02T01:15:00Z,booked,2026-03-05T14:00:00Z,CR2,,x\n")       # 9 fields
            fh.write("A3,P3,,2026-03-02T01:15:00Z,booked,2026-03-05T14:00:00Z,CR3,\n")              # empty fields
        rows = {r["appointment_id"]: r for r in spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(p)
                .cache().collect()}
        print("RA-1 rows read (header line not checked): %d" % len(rows))
        r7, r9, r8 = rows.get("A1"), rows.get("A2"), rows.get("A3")
        print("RA-1 seven fields: kept=%s eighth=%s corrupt=%r" % (r7 is not None, r7 and r7[FIELDS[7]],
                                                                      r7 and r7["_corrupt_record"]))
        print("RA-1 nine fields: corrupt is set=%s" % (r9 is not None and r9["_corrupt_record"] is not None))
        print("RA-1 unquoted empty facility_code=%r rescheduled=%r corrupt=%r"
              % (r8["facility_code"], r8[FIELDS[7]], r8["_corrupt_record"]))
        h = os.path.join(RA, "header-only.csv")
        with open(h, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(HEADER + "\n")
        print("RA-1 header-only file rows=%d" % spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(h).count())

        # RA-2 functions -----------------------------------------------------------------
        df = spark.createDataFrame([("2026-03-02T01:15:00Z",), ("02/03/2026 07:15",), (None,)], "s string")
        got = df.select("s", F.try_to_timestamp("s", F.lit(TS)).alias("t"),
                        F.unix_seconds(F.try_to_timestamp("s", F.lit(TS))).alias("u")).collect()
        for r in got:
            print("RA-2 try_to_timestamp(%r) is null=%s unix_seconds=%s" % (r["s"], r["t"] is None, r["u"]))
        spark.conf.set("spark.sql.session.timeZone", "Australia/Sydney")
        u_syd = df.select(F.unix_seconds(F.try_to_timestamp("s", F.lit(TS))).alias("u")).first()["u"]
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        print("RA-2 the same instant under session zone Australia/Sydney: unix_seconds=%s" % u_syd)
        arr = spark.range(1).select(
            F.when(F.lit(False), F.lit("x")).alias("w"),
            F.array_compact(F.array(F.lit(None).cast("string"), F.lit("b"), F.lit(None).cast("string"),
                                    F.lit("a"))).alias("c")).select("w", "c", F.get("c", 0).alias("g")).first()
        print("RA-2 when without otherwise=%r; array_compact=%s; get(c, 0)=%r" % (arr["w"], list(arr["c"]), arr["g"]))

        # RA-3 types -------------------------------------------------------------------------
        t = spark.range(2).select(F.array_compact(F.array(F.lit("a"), F.lit(None).cast("string"))).alias("ac"),
                                  F.unix_seconds(F.current_timestamp()).alias("us"))
        print("RA-3 array_compact(array(...)): %s; unix_seconds: %s; sum(unix_seconds): %s"
              % (t.schema["ac"].dataType.simpleString(), t.schema["us"].dataType.simpleString(),
                 t.agg(F.sum("us").alias("s")).schema["s"].dataType.simpleString()))

        # RA-4 duplicates ------------------------------------------------------------------
        d = spark.createDataFrame([("x", None), ("x", None), ("x", None), ("y", "1")], "a string, b string")
        firsts = d.dropDuplicates(["a", "b"])
        print("RA-4 three identical rows (with a null): dropDuplicates keeps %d of them; exceptAll returns %d extra"
              % (firsts.filter("a = 'x'").count(), d.exceptAll(firsts).count()))

        # RA-6 writing ---------------------------------------------------------------------
        parsed = spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(h)
        inc, exc_, rej = split_records(parsed)
        target = os.path.join(RA, "empty-included")
        inc.coalesce(1).write.mode("overwrite").parquet(target)
        files = sorted(os.listdir(target))
        print("RA-6 empty write files: %s" % ", ".join("%s(%d B)" % (f, os.path.getsize(os.path.join(target, f)))
                                                       for f in files if not f.startswith(".")))
        back = spark.read.parquet(target)
        print("RA-6 empty read back rows=%d schema=%s" % (back.count(), back.schema.simpleString()))
        try:
            inc.coalesce(1).write.parquet(target)
            print("RA-6 default mode on an existing path: no error")
        except Exception as exc:
            print("RA-6 default mode on an existing path raised %s; error classes: %s; sqlstate %s"
                  % (exc.__class__.__name__, classes(exc), state(exc)))

        # RA-7 reading Parquet; A9's and A2's formatted plans --------------------------------------
        nb = spark.read.parquet(os.path.join("output", "ch19", "normal", "included"))
        print("RA-7 read-back simpleString: %s" % nb.schema.simpleString())
        print("RA-7 every column nullable: %s" % all(f.nullable for f in nb.schema.fields))
        plan9 = plan_of(nb)
        with open(os.path.join(PLANS, "ch19-A9-read-formatted-plan.txt"), "w", encoding="utf-8") as fh:
            fh.write(plan9)
        print("RA-7 A9 plan: FileScan parquet present=%s" % ("Scan parquet" in plan9))
        normal = spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(os.path.join("data", "healix", "ch19",
                                                                                            "appointments.csv"))
        _i, ex2, _r = split_records(normal)
        plan2 = plan_of(ex2)
        with open(os.path.join(PLANS, "ch19-A2-excluded-formatted-plan.txt"), "w", encoding="utf-8") as fh:
            fh.write(plan2)
        names = sorted(set(re.findall(r"\(\d+\) ([A-Za-z]+)", plan2)))
        print("RA-7 A2 excluded plan node names: %s" % ", ".join(names))

        # RA-9 timestamps in Parquet ---------------------------------------------------------------
        for zone in ("UTC", "Australia/Sydney", "America/New_York"):
            spark.conf.set("spark.sql.session.timeZone", zone)
            again = spark.read.parquet(os.path.join("output", "ch19", "normal", "included"))
            src = spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(
                os.path.join("data", "healix", "ch19", "appointments.csv"))
            inc_z, _e, _r = split_records(src)
            print("RA-9 session zone %s: exceptAll both ways %d, %d" % (zone, inc_z.exceptAll(again).count(),
                                                                         again.exceptAll(inc_z).count()))
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    finally:
        spark.stop()
    print("RA CHECKS RECORDED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
