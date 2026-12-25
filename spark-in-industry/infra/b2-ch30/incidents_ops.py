"""Book 2, Chapter 30, platform lab b2-ch30: incidents F5, F8, F9 and F10 (draft v0.12, not run).

    incidents_ops.py --incident F5|F8|F9|F10 --phase baseline|inject|rerun|recover|negative --files <volume folder> --schema <catalog.schema>

Every phase writes one evidence JSON, also when it then ends with an error on purpose. rerun exists only for F8.
"""
import argparse
import contextlib
import hashlib
import io
import json
import os
import re
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

WEEK = ("2026-03-30", "2026-04-05")
PARTS = 64
SALTS = 16


def save(spark, args, evidence):
    text = json.dumps(evidence, sort_keys=True)
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(
        "%s/evidence/%s-%s" % (args.files, args.incident.lower(), args.phase))
    print(text)


def read_csv(spark, args, name):
    return spark.read.option("header", True).csv("%s/%s" % (args.files, name))


def pairs(frame, *columns):
    return [[r[c] for c in columns] for r in frame.orderBy(columns[0]).collect()]


# ---------- F5: late events ----------
def f5_events(spark, args):
    zones = read_csv(spark, args, "facilities.csv").select("facility_code", "timezone")
    return (read_csv(spark, args, "F5/events.csv")
            .withColumn("event_time", F.to_timestamp("event_time_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .withColumn("ingest_time", F.to_timestamp("ingest_time_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .join(zones, "facility_code")
            .withColumn("local_date", F.to_date(F.from_utc_timestamp("event_time", F.col("timezone"))).cast("string")))


def attendance(spark, args, events):
    """Check-ins of the reported week, one for each event_id, with a row for every clinic."""
    clinics = read_csv(spark, args, "facilities.csv").select("facility_code")
    counted = (events.where(F.col("local_date").between(*WEEK) & (F.col("event_type") == "check_in")).dropDuplicates(["event_id"])
               .groupBy("facility_code").agg(F.count("*").alias("attended")))
    return clinics.join(counted, "facility_code", "left").fillna(0, ["attended"])


def completeness(spark, args, events, table, version):
    """The control of F5: one version of the report against all events that have arrived. Returns the number of missing check-ins."""
    reported = spark.table(table).where("version = %d" % version).agg(F.sum("attended")).first()[0]
    return attendance(spark, args, events).agg(F.sum("attended")).first()[0] - reported


def f5(spark, args):
    table, record = args.schema + ".f5_report", args.schema + ".f5_corrections"
    settings = json.loads(spark.read.option("wholetext", True).text(args.files + "/F5/report-settings.json").first()[0])
    events = f5_events(spark, args)
    cut = settings["report_cut_off_utc"]

    def publish(frame, version, label):
        spark.sql("DELETE FROM %s WHERE version = %d" % (table, version))
        (frame.select(F.lit(version).alias("version"), F.lit(label).alias("label"), "facility_code", "attended")
         .write.mode("append").saveAsTable(table))
    if args.phase == "baseline":
        spark.sql("CREATE OR REPLACE TABLE %s (version INT, label STRING, facility_code STRING, attended BIGINT)" % table)
        known = events.where(F.col("ingest_time_utc") <= cut)
        publish(attendance(spark, args, known), 1, "published")
        save(spark, args, {"attended": pairs(spark.table(table), "facility_code", "attended"), "missing_check_ins": completeness(spark, args, known, table, 1)})
        return
    if args.phase in ("inject", "negative"):
        # The late files have arrived. Without the control nothing happens. With it, the report is recognized as incomplete.
        missing = completeness(spark, args, events, table, 1)
        shown = pairs(spark.table(table).where("version = 1"), "facility_code", "attended")
        save(spark, args, {"attended": shown, "missing_check_ins": missing})
        if args.phase == "negative":
            raise SystemExit("REPORT INCOMPLETE: %d check-ins arrived after version 1" % missing)
        return
    # Where was the watermark when each line arrived? The largest earlier event time, less the delay.
    earlier = Window.orderBy(F.unix_timestamp("ingest_time")).rangeBetween(Window.unboundedPreceding, -1)
    first = Window.partitionBy("event_id").orderBy("ingest_time")
    late = (events.withColumn("mark", F.max(F.unix_timestamp("event_time")).over(earlier) - settings["watermark_delay_hours"] * 3600)
            .withColumn("r", F.row_number().over(first)).where("r = 1")
            .where((F.col("ingest_time_utc") > cut) & F.col("local_date").between(*WEEK)))
    inside = [r[0] for r in late.where(F.unix_timestamp("event_time") >= F.col("mark")).select("event_id").orderBy("event_id").collect()]
    beyond = [r[0] for r in late.where(F.unix_timestamp("event_time") < F.col("mark")).select("event_id").orderBy("event_id").collect()]
    results = []
    for _ in range(2):  # the second round repeats the correction and must change nothing
        publish(attendance(spark, args, events), 2, "corrected")
        results.append(pairs(spark.table(table).where("version = 2"), "facility_code", "attended"))
    (spark.createDataFrame([(1, 2, len(inside) + len(beyond), ", ".join(settings["consumers"]))],
                           "replaced_version int, new_version int, late_events int, consumers_to_notify string")
     .write.mode("overwrite").saveAsTable(record))
    save(spark, args, {"inside_delay": inside, "beyond_delay": beyond, "attended": results[0], "repeat_unchanged": results[0] == results[1],
                       "version_1_kept": pairs(spark.table(table).where("version = 1"), "facility_code", "attended"),
                       "missing_check_ins": completeness(spark, args, events, table, 2), "consumers_to_notify": settings["consumers"]})


# ---------- F8: staging files ----------
def f8_rows(spark, args):
    """The 170 appointments of the week, in a fixed order."""
    data = read_csv(spark, args, "F9/appointments.csv").where("appointment_id NOT LIKE 'TEST-%'").orderBy("appointment_id").collect()
    return [",".join(r[c] or "" for c in ("appointment_id", "facility_code", "local_date", "status")) for r in data]


def write_file(path, lines):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def read_file(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read().splitlines()


def token_of(path):
    return re.search(r"part-\d+-(t-[0-9a-f]+)\.csv$", path).group(1)


def staging_files(root):
    return sorted(os.path.relpath(os.path.join(folder, name), root) for folder, _, names in os.walk(root) for name in names)


def checksums(root, names):
    return {n: hashlib.sha256("\n".join(read_file(root + "/" + n)).encode("utf-8")).hexdigest() for n in names}


def publish_run(spark, args, table, run_id, lines):
    """The corrected job: own folder, own files only, a check of the number of rows, then one replacing write."""
    folder = "%s/staging/weekly_pack/run_id=%s" % (args.files, run_id)
    for k in range(4):
        write_file("%s/part-%05d.csv" % (folder, k), lines[k::4])
    found = [line for name in sorted(os.listdir(folder)) for line in read_file(folder + "/" + name)]
    if len(found) != len(lines):
        raise SystemExit("PUBLICATION REFUSED: %d rows in staging, %d expected" % (len(found), len(lines)))
    (spark.createDataFrame([tuple(line.split(",")) for line in found], "appointment_id string, facility_code string, local_date string, status string")
     .write.mode("overwrite").saveAsTable(table))
    for name in os.listdir(folder):
        os.remove(folder + "/" + name)
    os.rmdir(folder)
    rows = sorted(",".join(r) for r in spark.table(table).collect())
    return {"rows": len(rows), "sha256": hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()}


def f8(spark, args):
    root, table = args.files + "/staging", args.schema + ".f8_weekly"
    lines = f8_rows(spark, args)
    listing = [r.asDict() for r in read_csv(spark, args, "F8/staging-files.csv").collect()]
    registry = {r["attempt_token"]: r.asDict() for r in read_csv(spark, args, "F8/run-registry.csv").collect()}
    shared = root + "/weekly_pack/"
    if args.phase == "baseline":
        # Staging as it was before the incident: a committed run, and a second job that is still working.
        for item in listing:
            if registry[token_of(item["path"])]["run_id"] in ("run-021", "cdc-118"):
                write_file(args.files + "/" + item["path"], ["%s row %d" % (item["path"], n) for n in range(int(item["rows"]))])
        save(spark, args, {"files": staging_files(root), "result": publish_run(spark, args, table, "run-020", lines)})
    elif args.phase == "inject":
        write_file(shared + "part-00000-t-91c4.csv", lines[:43])
        write_file(shared + "part-00001-t-91c4.csv", lines[43:86])
        save(spark, args, {"parts_written": 2, "parts_planned": 4, "rows_written": 86})
        raise SystemExit("WORKER LOST: run-022 ended before publication")
    elif args.phase == "rerun":
        write_file(shared + "part-00000-t-b2e8.csv", lines[:85])
        write_file(shared + "part-00001-t-b2e8.csv", lines[85:])
        # The faulty rule of the story: read the shared folder. All files are new in this lab, so the listing's times are used.
        times = {item["path"].rsplit("/", 1)[1]: item["modified_utc"] for item in listing}
        found = [line for name in sorted(os.listdir(shared)) if times[name] >= "2026-04-06" for line in read_file(shared + name)]
        save(spark, args, {"rows_expected": len(lines), "rows_read": len(found), "distinct_rows": len(set(found))})
        raise SystemExit("PUBLICATION REFUSED: %d rows in staging, %d expected" % (len(found), len(lines)))
    elif args.phase == "recover":
        before = staging_files(root)
        groups = {"committed": [], "live": [], "orphaned": []}
        for name in before:
            run = registry[token_of(name)]
            kind = "live" if run["state"] == "RUNNING" else "committed" if run["published"] == "true" else "orphaned"
            groups[kind].append(name)
        kept = groups["committed"] + groups["live"]
        sums = checksums(root, kept)
        for name in groups["orphaned"]:
            os.remove(root + "/" + name)
        after = staging_files(root)
        results = [publish_run(spark, args, table, run_id, lines) for run_id in ("run-024", "run-025")]
        save(spark, args, {"groups": groups, "after": after, "unrelated_files_unchanged": checksums(root, kept) == sums,
                           "result": results[0], "repeat_unchanged": results[0] == results[1]})
    else:
        # The original failure again: a dead run leaves files in the shared folder. The corrected job must not see them.
        dead = shared + "part-00000-t-dead.csv"
        write_file(dead, lines[:43])
        try:
            result = publish_run(spark, args, table, "run-026", lines)
        finally:
            os.remove(dead)
        save(spark, args, {"result": result, "files": staging_files(root)})


# ---------- F9: a green run with a wrong number ----------
def f9_report(spark, args, corrected):
    """The report from the delivered SQL file, or from the same statement with the corrected condition."""
    statement = spark.read.option("wholetext", True).text(args.files + "/F9/transform.sql").first()[0]
    faulty = "WHERE record_type <> 'test'"
    if faulty not in statement:
        raise SystemExit("transform.sql does not contain the expected condition")
    if corrected:
        statement = statement.replace(faulty, "WHERE NOT (record_type <=> 'test')")
    return spark.sql(statement.replace("silver.appointments", "f9_silver"))


def f9_gate(spark, args, report):
    """The control of F9: every clinic's totals against the front desk's own count."""
    desk = read_csv(spark, args, "F9/front-desk-totals.csv").select(
        "facility_code", F.col("scheduled").cast("bigint").alias("s"), F.col("attended").cast("bigint").alias("a"))
    return pairs(desk.join(report, "facility_code", "left").where("NOT (s <=> scheduled AND a <=> attended)")
                 .select("facility_code", (F.col("a") - F.coalesce("attended", F.lit(0))).alias("missing")), "facility_code", "missing")


def f9(spark, args):
    table = args.schema + ".f9_attendance"
    data = read_csv(spark, args, "F9/appointments.csv")
    if args.phase == "baseline":  # before the clinic software changed, every row had a record type
        data = data.withColumn("record_type", F.coalesce("record_type", F.lit("patient")))
    data.createOrReplaceTempView("f9_silver")
    wrong, right = f9_report(spark, args, False), f9_report(spark, args, True)
    show = ("facility_code", "scheduled", "attended")
    if args.phase == "baseline":
        save(spark, args, {"report": pairs(wrong, *show), "differences": f9_gate(spark, args, wrong)})
    elif args.phase == "inject":
        wrong.write.mode("overwrite").saveAsTable(table)
        save(spark, args, {"report": pairs(spark.table(table), *show), "differences": f9_gate(spark, args, wrong), "errors": 0})
    elif args.phase == "recover":
        results = []
        for _ in range(2):
            differences = f9_gate(spark, args, right)
            if differences:
                raise SystemExit("QUALITY GATE: the report differs from the front desk: %s" % differences)
            right.write.mode("overwrite").saveAsTable(table)
            results.append(pairs(spark.table(table), *show))
        save(spark, args, {"report": results[0], "repeat_unchanged": results[0] == results[1], "rows_read": data.count(),
                           "rows_without_type": data.where("record_type IS NULL").count(), "test_rows": data.where("record_type = 'test'").count()})
    else:
        differences = f9_gate(spark, args, wrong)
        save(spark, args, {"differences": differences, "published_report": pairs(spark.table(table), *show)})
        if differences:
            raise SystemExit("QUALITY GATE: the report differs from the front desk: %s" % differences)


# ---------- F10: skew ----------
def largest_partition(frame):
    return frame.groupBy(F.spark_partition_id().alias("p")).count().agg(F.max("count")).first()[0]


def plan_text(frame):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        frame.explain()
    return out.getvalue()[:4000]


def f10(spark, args):
    kiosks = read_csv(spark, args, "F10/kiosks.csv")

    def pings(week):
        counts = read_csv(spark, args, "F10/pings-week-%d.csv" % week).withColumn("pings", F.col("pings").cast("int"))
        return counts.select("device_id", F.explode(F.sequence(F.lit(1), F.col("pings"))).alias("ping_no"))

    def skew(frame):
        top = frame.groupBy("device_id").count().orderBy(F.col("count").desc(), "device_id").first()
        return {"device_id": top[0], "rows": top[1], "share_percent": round(100.0 * top[1] / frame.count(), 1)}

    def plain(frame):
        """The job as it was written: all rows of one device meet in one partition."""
        spread = frame.repartition(PARTS, "device_id")
        joined = spread.join(kiosks.hint("merge"), "device_id")
        return spread, joined.groupBy("facility_code").agg(F.count("*").alias("pings"))

    def salted(frame):
        """The same join with a salt: the rows of one device are divided, and each kiosk row is repeated for every salt."""
        spread = frame.withColumn("salt", F.pmod("ping_no", F.lit(SALTS)).cast("int")).repartition(PARTS, "device_id", "salt")
        copies = kiosks.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALTS - 1))))
        return spread, spread.join(copies.hint("merge"), ["device_id", "salt"]).groupBy("facility_code").agg(F.count("*").alias("pings"))

    def measured(build, frame):
        started = time.monotonic()
        spread, result = build(frame)
        rows = pairs(result, "facility_code", "pings")
        return {"result": rows, "seconds": round(time.monotonic() - started, 1), "largest_partition": largest_partition(spread), "plan": plan_text(result)}
    if args.phase in ("baseline", "inject"):
        frame = pings(1 if args.phase == "baseline" else 2)
        save(spark, args, dict(measured(plain, frame), rows=frame.count(), top_device=skew(frame)))
    elif args.phase == "recover":
        frame = pings(2)
        before, after = measured(plain, frame), measured(salted, frame)
        small = pairs(frame.join(kiosks.hint("broadcast"), "device_id").groupBy("facility_code").agg(F.count("*").alias("pings")), "facility_code", "pings")
        save(spark, args, {"before": before, "after": after, "same_result": before["result"] == after["result"], "broadcast_same_result": small == before["result"],
                           "largest_partition_before": before["largest_partition"], "largest_partition_after": after["largest_partition"], "limit": 300000})
    else:
        # The control of F10: it looks at the distribution before the expensive step starts.
        found = {week: skew(pings(week)) for week in (1, 2)}
        save(spark, args, {"week_1": found[1], "week_2": found[2], "limit_percent": 20})
        if found[2]["share_percent"] > 20:
            raise SystemExit("SKEW ALERT: device %(device_id)s has %(share_percent)s percent of the rows" % found[2])


def main(argv=None):
    parser = argparse.ArgumentParser(description="Incidents F5, F8, F9 and F10")
    parser.add_argument("--incident", choices=["F5", "F8", "F9", "F10"], required=True)
    parser.add_argument("--phase", choices=["baseline", "inject", "rerun", "recover", "negative"], required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args(argv)
    if args.phase == "rerun" and args.incident != "F8":
        parser.error("the phase rerun belongs to F8")
    spark = SparkSession.builder.appName("b2-ch30-%s-%s" % (args.incident, args.phase)).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    {"F5": f5, "F8": f8, "F9": f9, "F10": f10}[args.incident](spark, args)


if __name__ == "__main__":
    main()
