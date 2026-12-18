"""Chapter 21 Section 21.6 Modify experiments 3a-3g, plus the RA checks this pack records (RA-1, RA-4, RA-9).

Scratch only: every table this script writes is under output/ch21/scratch/; output/ch21/normal/ is only read
(versionAsOf / timestampAsOf / history / its _delta_log files) and copied with shutil.copytree for 3f.
A scratch table that "starts from version 4" is normal version 4 read with versionAsOf and written with
format("delta").mode("overwrite") to a new path: its own version 0. Each experiment prints RESULT lines
(the facts the notebook compares with the chapter's prediction) and recorded lines (not checked).
Run from the workspace root after a normal run of labs/ch21/healix_table.py:
    python labs/ch21/scratch_modify.py <3a | 3b | 3c | 3d | 3e | 3f | 3g | ra>
"""
import json
import os
import re
import shutil
import sys

NORMAL = os.path.join("output", "ch21", "normal", "appointments")
SCRATCH = os.path.join("output", "ch21", "scratch")
EXP = ("3a", "3b", "3c", "3d", "3e", "3f", "3g", "ra")


def main(argv):
    if len(argv) != 1 or argv[0] not in EXP:
        sys.stderr.write("usage: scratch_modify.py <%s>\n" % " | ".join(EXP))
        return 2
    exp = argv[0]
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(os.path.join("labs", "ch21")),
                  os.path.abspath(".")):
        if where not in sys.path:
            sys.path.insert(1, where)
    from apply import FIELDS, checksum, read_extract
    from table import latest_of, merge_builder, prepare
    from tools.delta_jars import checked_jar_paths
    if exp == "3a":  # plain Python only
        logdir = os.path.join(NORMAL, "_delta_log")
        names = sorted(os.listdir(logdir))
        commits = [n for n in names if n.endswith(".json") and not n.startswith(".")]
        print("recorded _delta_log listing: %s" % ", ".join(names))
        print("RESULT 3a commit_files=%d first=%s last=%s checkpoints=%d"
              % (len(commits), commits[0], commits[-1], len([n for n in names if "checkpoint" in n])))
        firsts = []
        with open(os.path.join(logdir, "00000000000000000005.json"), encoding="utf-8") as fh:
            for line in fh:
                d = json.loads(line)
                firsts.append(next(iter(d)))
                if "commitInfo" in d:
                    ci = d["commitInfo"]
                    print("RESULT 3a commitInfo operation=%s userMetadata=%s" % (ci.get("operation"),
                                                                               ci.get("userMetadata")))
        print("recorded 3a first keys: %s" % firsts)
        print("RESULT 3a commitInfo=%d add=%d remove=%d (add/remove counts recorded, not checked)"
              % (firsts.count("commitInfo"), firsts.count("add"), firsts.count("remove")))
        return 0

    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch21-scratch-%s" % exp)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.jars", ",".join(checked_jar_paths()))
             .getOrCreate())
    normal = os.path.abspath(NORMAL)

    def at(path, v):
        return spark.read.format("delta").option("versionAsOf", v).load(path)

    def from_v4(name):
        path = os.path.abspath(os.path.join(SCRATCH, name))
        shutil.rmtree(path, ignore_errors=True)
        at(normal, 4).write.format("delta").mode("overwrite").save(path)
        return path

    def versions(path):
        return [(x["version"], x["operation"]) for x in
                DeltaTable.forPath(spark, path).history().select("version", "operation").orderBy("version").collect()]

    def err(tag, exc):
        cond = getattr(exc, "getCondition", None)
        state = getattr(exc, "getSqlState", None)
        print("RESULT %s exception=%s condition=%s sqlstate=%s" % (tag, exc.__class__.__name__,
                                                                   cond() if cond else "-", state() if state else "-"))
        print("recorded %s message: %s" % (tag, str(exc).splitlines()[0][:400]))
        java = getattr(exc, "java_exception", None)
        chain = []
        while java is not None and len(chain) < 6:  # a Py4JJavaError: the JVM exception and its causes
            m = re.match(r"\[([A-Z_.]+)\]", str(java.getMessage() or ""))
            chain.append("%s %s" % (java.getClass().getName(), m.group(1) if m else "-"))
            java = java.getCause()
        if chain:
            print("RESULT %s java_chain=%s" % (tag, " <- ".join(chain)))

    def cks(df):
        return checksum(df).collect()[0][0]

    delta09 = read_extract(spark, os.path.join("data", "healix", "ch21", "delta-2026-03-09.csv"))
    try:
        if exp == "3b":
            p = from_v4("3b-i")
            try:
                merge_builder(DeltaTable.forPath(spark, p), delta09).execute()
                print("RESULT 3b-i merge succeeded")
            except Exception as exc:
                err("3b-i", exc)
            print("RESULT 3b-i history=%s" % versions(p))
            p = from_v4("3b-ii")
            merge_builder(DeltaTable.forPath(spark, p),
                          delta09.filter(F.col("appointment_id").isin("A20-0576", "A20-0577"))).execute()
            m = DeltaTable.forPath(spark, p).history(1).collect()[0]["operationMetrics"]
            df = at(p, 1)
            r = df.agg(F.count("*").alias("n"), F.countDistinct("appointment_id").alias("d")).collect()[0]
            print("RESULT 3b-ii inserted=%s rows=%d distinct=%d" % (m["numTargetRowsInserted"], r["n"], r["d"]))
        elif exp == "3c":
            p = from_v4("3c")
            latest = latest_of(prepare(delta09))
            (DeltaTable.forPath(spark, p).alias("t").merge(latest.alias("s"), "t.appointment_id = s.appointment_id")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            m = DeltaTable.forPath(spark, p).history(1).collect()[0]["operationMetrics"]
            print("RESULT 3c inserted=%s updated=%s" % (m["numTargetRowsInserted"], m["numTargetRowsUpdated"]))
            got, v5 = at(p, 1), at(normal, 5)
            missing = sorted(x[0] for x in v5.exceptAll(got).select("appointment_id").collect())
            extra = sorted(x[0] for x in got.exceptAll(v5).select("appointment_id").collect())
            print("RESULT 3c missing=%d extra=%d ids=%s" % (len(missing), len(extra), ",".join(extra)))
            print("recorded 3c A20-0153 now: %s" % [tuple(x) for x in got.filter("appointment_id = 'A20-0153'")
                                                   .select("status", "source_sequence").collect()])
            DeltaTable.forPath(spark, p).restoreToVersion(0)
            now, v4 = at(p, 2), at(normal, 4)
            print("RESULT 3c restored missing=%d extra=%d history_versions=%d"
                  % (v4.exceptAll(now).count(), now.exceptAll(v4).count(), len(versions(p))))
        elif exp == "3d":
            h = DeltaTable.forPath(spark, normal).history()
            s = {x["version"]: x["s"] for x in h.select(
                "version", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS").alias("s")).collect()}
            mid = h.filter("version = 3").select(F.date_format(F.col("timestamp") + F.expr("INTERVAL 1 MILLISECOND"),
                                                               "yyyy-MM-dd HH:mm:ss.SSS")).collect()[0][0]
            print("recorded 3d commit times (UTC, formatted in Spark): %s" % s)
            for tag, ts in (("3d-i-v3", s[3]), ("3d-i-between", mid), ("3d-i-Z", s[3].replace(" ", "T") + "Z")):
                df = spark.read.format("delta").option("timestampAsOf", ts).load(normal)
                print("RESULT %s rows=%d checksum=%d (timestampAsOf %s)" % (tag, df.count(), cks(df), ts))
            local = h.filter("version = 3").collect()[0]["timestamp"]
            print("recorded 3d-ii collected timestamp: %r (TZ=%s)" % (local, os.environ.get("TZ")))
            try:
                df = spark.read.format("delta").option("timestampAsOf", str(local)).load(normal)
                print("RESULT 3d-ii read rows=%d" % df.count())
            except Exception as exc:
                err("3d-ii", exc)
        elif exp == "3e":
            p = from_v4("3e")
            row = at(p, 0).limit(1).withColumn("booking_channel", F.lit("phone"))
            one = spark.createDataFrame(row.collect(), row.schema)
            try:
                one.write.format("delta").mode("append").save(p)
                print("RESULT 3e-first append succeeded")
            except Exception as exc:
                err("3e-first", exc)
            print("RESULT 3e-first history_versions=%d" % len(versions(p)))
            one.write.format("delta").mode("append").option("mergeSchema", "true").save(p)
            df = spark.read.format("delta").load(p)
            print("RESULT 3e-second history_versions=%d columns=%d null_channel=%d"
                  % (len(versions(p)), len(df.columns), df.filter(F.col("booking_channel").isNull()).count()))
        elif exp == "3f":
            p = os.path.abspath(os.path.join(SCRATCH, "vacuum"))
            shutil.rmtree(p, ignore_errors=True)
            shutil.copytree(normal, p)
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            DeltaTable.forPath(spark, p).vacuum(0)
            print("RESULT 3f history_operations=%s" % [op for _, op in versions(p)])
            print("RESULT 3f v1_count=%d" % at(p, 1).count())
            try:
                print("RESULT 3f v1_checksum=%d" % cks(at(p, 1)))
            except Exception as exc:
                err("3f-v1-checksum", exc)
            df = spark.read.format("delta").load(p)
            print("RESULT 3f latest rows=%d checksum=%d" % (df.count(), cks(df)))
        elif exp == "3g":
            sql = spark.sql("DESCRIBE HISTORY delta.`%s`" % normal)
            api = DeltaTable.forPath(spark, normal).history()
            print("recorded 3g columns: %s" % sql.columns)
            print("RESULT 3g same_columns=%s" % (sql.columns == api.columns))
            print("RESULT 3g default_order=%s" % [x[0] for x in sql.select("version").collect()])
            keep = ["version", "operation", "userMetadata", "operationMetrics"]
            a = sorted((x[0], x[1], x[2], sorted(x[3].items()) if x[3] else []) for x in sql.select(*keep).collect())
            b = sorted((x[0], x[1], x[2], sorted(x[3].items()) if x[3] else []) for x in api.select(*keep).collect())
            print("RESULT 3g same_rows=%s versions=%d" % (a == b, len(a)))
        elif exp == "ra":
            import delta
            import importlib.metadata
            print("RESULT RA-1 package=%s module_attribute=%s (the module attribute is not the pin)"
                  % (importlib.metadata.version("delta-spark"), delta.__version__))
            p = from_v4("ra-4")
            n0 = len(versions(p))
            from table import create_builder
            create_builder(spark, p).execute()
            print("RESULT RA-4 versions_before=%d versions_after=%d" % (n0, len(versions(p))))
            df = at(normal, 5).filter(F.month("scheduled_start_utc") == 3)
            off = df.select(((F.unix_timestamp(F.from_utc_timestamp("scheduled_start_utc", "Australia/Sydney"))
                              - F.unix_timestamp("scheduled_start_utc")) / 3600).alias("h")).distinct().collect()
            print("RESULT RA-9 march_offsets_hours=%s" % sorted(x[0] for x in off))
            print("RESULT RA-2 schema=%s" % at(normal, 0).schema.simpleString())
            _ = FIELDS
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
