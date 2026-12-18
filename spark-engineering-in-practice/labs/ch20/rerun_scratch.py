"""Chapter 20 scratch experiments 3a, 3c, 3d, 3e and 3g (Section 20.6). 3b is two normal runs of the
application with a listing after each; 3f is two scratch copies of the application (tools/ch20_scratch.py).

Writes only under output/ch20/scratch/. 3c and 3d read output/ch20/normal/ (run the application in normal
mode first). Each experiment prints what it observed and one line saying whether that is the chapter's
prediction; recorded observations (3c, 3g) are printed as RECORDED. Exit 0 unless the script cannot run.

    python labs/ch20/rerun_scratch.py <3a-baseline | 3a | 3c | 3d | 3e | 3g>
"""
import contextlib
import io
import os
import re
import sys

sys.path.insert(1, os.path.abspath("labs/ch20"))
from apply import FIELDS, LOG_SCHEMA, OUTCOMES, classify, next_state, read_extract  # noqa: E402

DATA = os.path.join("data", "healix", "ch20")
SCRATCH = os.path.join("output", "ch20", "scratch")
NORMAL = os.path.join("output", "ch20", "normal")
EXTRACTS = ["delta-2026-03-06.csv", "delta-2026-03-07.csv", "delta-2026-03-08.csv"]


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def sqlstate(exc):
    for e in (exc, getattr(exc, "__cause__", None)):
        try:
            if e is not None and e.getSqlState():
                return e.getSqlState()
        except Exception:
            pass
    m = re.search(r"SQLSTATE: ([0-9A-Z]{5})", str(exc))
    return m.group(1) if m else "-"


def verdict(name, ok):
    print("%s %s" % (name, "AS PREDICTED" if ok else "DIFFERS FROM THE PREDICTION (report it)"))


def counts(classified):
    c = {o: 0 for o in OUTCOMES}
    for r in classified.groupBy("outcome").count().collect():
        c[r["outcome"]] = r["count"]
    return c


def main(argv):
    if len(argv) != 1 or argv[0] not in ("3a-baseline", "3a", "3c", "3d", "3e", "3g"):
        sys.stderr.write("usage: rerun_scratch.py <3a-baseline | 3a | 3c | 3d | 3e | 3g>\n")
        return 2
    name = argv[0]
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch20-scratch-" + name)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        base = read_extract(spark, os.path.join(DATA, "baseline.csv"))
        if name == "3a-baseline":
            target = os.path.join(SCRATCH, "appended")
            base.coalesce(1).write.mode("overwrite").parquet(target)
            print("3a baseline written to %s with overwrite: %d rows" % (target, spark.read.parquet(target).count()))
        elif name == "3a":
            target = os.path.join(SCRATCH, "appended")
            for f in EXTRACTS:  # the naive nightly job: every extract appended
                read_extract(spark, os.path.join(DATA, f)).coalesce(1).write.mode("append").parquet(target)
            r = spark.read.parquet(target).agg(F.count("*").alias("n"),
                                               F.countDistinct("appointment_id").alias("d")).collect()[0]
            print("3a appended rows=%d distinct bookings=%d" % (r["n"], r["d"]))
            verdict("3a", (r["n"], r["d"]) in ((620, 575), (740, 575)))
        elif name == "3c":
            log_dir = os.path.join(NORMAL, "batch_log")
            plain = spark.read.parquet(log_dir)
            print("3c without a schema: %s" % plain.schema.simpleString())
            with_schema = spark.read.schema(LOG_SCHEMA).parquet(log_dir)
            print("3c with LOG_SCHEMA: %s" % with_schema.schema.simpleString())
            last = plain.schema.fields[-1]
            print("3c RECORDED: batch_id without a schema is column %d of %d, type %s; with LOG_SCHEMA %s"
                  % (len(plain.schema.fields), len(plain.schema.fields), last.dataType.simpleString()
                     if last.name == "batch_id" else "(not last)",
                     with_schema.schema["batch_id"].dataType.simpleString()))
        elif name == "3d":
            final = spark.read.parquet(os.path.join(NORMAL, "state", "as-of-2026-03-08"))
            delta = read_extract(spark, os.path.join(DATA, "delta-2026-03-06.csv"))
            d, c = delta.alias("d"), final.alias("c")
            same = F.lit(True)
            for f in FIELDS[1:]:
                same = same & F.col("d." + f).eqNullSafe(F.col("c." + f))
            wins = (d.join(c, F.col("d.appointment_id") == F.col("c.appointment_id"), "left")
                    .select(*[F.col("d." + f).alias(f) for f in FIELDS],
                            F.when(F.col("c.appointment_id").isNull(), "inserted").when(same, "unchanged")
                            .otherwise("updated").alias("outcome")))
            results = {}
            for rule, cl in (("the extract always wins", wins), ("this chapter's rule", classify(final, delta))):
                cnt = counts(cl)
                nxt = next_state(final, cl)
                miss, extra = final.exceptAll(nxt).count(), nxt.exceptAll(final).count()
                ids = [r["appointment_id"] for r in cl.filter(F.col("outcome").isin("updated", "stale"))
                       .orderBy("appointment_id").collect()]
                results[rule] = (cnt, miss, extra, ids)
                print("3d %s: %s; missing=%d extra=%d; updated or stale: %s"
                      % (rule, " ".join("%s=%d" % (o, cnt[o]) for o in OUTCOMES), miss, extra, ", ".join(ids)))
            w, r = results["the extract always wins"], results["this chapter's rule"]
            verdict("3d", w[0]["updated"] == 2 and w[0]["unchanged"] == 38 and w[1:] == (2, 2, ["A20-0501", "A20-0502"])
                    and r[0]["stale"] == 2 and r[0]["unchanged"] == 38 and r[1:3] == (0, 0))
        elif name == "3e":
            target = os.path.join(SCRATCH, "current")
            base.coalesce(1).write.mode("overwrite").parquet(target)
            current = spark.read.parquet(target)
            print("3e baseline written to %s: %d rows" % (target, current.count()))
            delta = read_extract(spark, os.path.join(DATA, "delta-2026-03-06.csv"))
            nxt = next_state(current, classify(current, delta))
            try:
                nxt.coalesce(1).write.mode("overwrite").parquet(target)
                print("3e the write to the path it reads succeeded")
                ok = False
            except Exception as exc:
                print("3e the write raised %s; error classes: %s; sqlstate %s"
                      % (exc.__class__.__name__, classes(exc), sqlstate(exc)))
                ok = "FAILED_READ_FILE.FILE_NOT_EXIST" in classes(exc)
            left = sorted(os.listdir(target)) if os.path.isdir(target) else None
            data_files = [f for f in (left or []) if f.startswith("part-")]
            print("3e afterwards %s: %s; data files %d" % (target, "missing" if left is None else
                                                           (", ".join(left) or "(empty)"), len(data_files)))
            verdict("3e", ok and left is not None and not data_files)
        elif name == "3g":
            delta = read_extract(spark, os.path.join(DATA, "delta-2026-03-06.csv"))
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                classify(base, delta).explain()
            plan = buf.getvalue()
            print(plan.rstrip())
            joins = sorted(set(re.findall(r"(\w+Join)\b[^\n]*?(LeftOuter|Inner|LeftAnti)", plan)))
            print("3g RECORDED: join operators %s; Exchange present=%s"
                  % (", ".join("%s %s" % j for j in joins) or "-", "Exchange" in plan))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
