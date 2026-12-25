"""Book 2, Chapter 29, platform lab b2-ch29: the weekly pack in two stages, extract and publish (draft v0.12, not run).

    healix_job.py --stage extract --week-start 2026-03-30 --input <landing> --stage-dir <folder> ...
    healix_job.py --stage publish ... --output <gold> --evidence <evidence folder>

extract validates the input and writes the silver stage. publish reads that stage and writes the pack. A failed publish can
therefore be repeated without a second extract.
"""
import argparse
import datetime as dt
import hashlib
import json
import sys
import uuid

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# --- weekly-pack core: the rules of Book 1 Chapter 34, labs/ch34/capstone.py; identical in every lab folder ---
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
REASONS = ["columns", "id", "facility", "timestamp", "status", "sequence"]
TS = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
CLINIC_COUNTS = ["scheduled", "attended", "did_not_attend", "cancelled", "rescheduled", "booked", "patients"]


def sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def get_spark(app_name):
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def read_inputs(spark, prefix):
    """(lines, file records). Whole files are read, so line numbers and SHA-256 values describe the delivered bytes."""
    raw = (spark.read.format("binaryFile").option("pathGlobFilter", "*.csv").load(prefix)
           .select(F.element_at(F.split("path", "/"), -1).alias("file"), "content")
           .select("file", F.sha2("content", 256).alias("sha256"), F.decode("content", "UTF-8").alias("text")))
    parts = raw.select("file", "sha256", F.posexplode(F.split("text", "\n", -1)).alias("pos", "text"))
    ends = parts.groupBy("file", "sha256").agg(F.max("pos").alias("last"))
    records = [{"file": r["file"], "lines": r["last"] - 1, "sha256": r["sha256"]}
               for r in ends.orderBy("file").collect()]
    lines = (parts.join(ends.select("file", "last"), "file")
             .where((F.col("pos") >= 1) & (F.col("pos") < F.col("last")) & F.col("file").startswith("extract-"))
             .select("file", (F.col("pos") + 1).cast("int").alias("line"), "text"))
    return lines, records


def read_facilities(spark, prefix):
    return (spark.read.option("header", True).option("inferSchema", False)
            .csv(prefix.rstrip("/") + "/facilities.csv"))


def validate(lines, facilities):
    """(valid versions, quarantine): one reason per bad line, the first rule that applies."""
    codes = [r["facility_code"] for r in facilities.select("facility_code").collect()]
    cells = F.split("text", ",", -1)
    f = [F.get(cells, F.lit(k)) for k in range(7)]
    reason = (F.when(F.size(cells) != 7, "columns").when(f[0] == "", "id").when(~f[2].isin(codes), "facility")
              .when(~(f[3].rlike(TS) & f[6].rlike(TS)), "timestamp").when(~f[4].isin(STATUSES), "status")
              .when(~f[5].rlike(r"^\d+$"), "sequence"))
    tagged = lines.withColumn("reason", reason)
    quarantine = tagged.where("reason is not null").select("file", "line", "reason", "text")
    valid = tagged.where("reason is null").select(
        f[0].alias("appointment_id"), f[1].alias("patient_id"), f[2].alias("facility_code"),
        F.to_timestamp(f[3], TS_FMT).alias("scheduled_start_utc"), f[4].alias("status"),
        f[5].cast("bigint").alias("source_sequence"))
    return valid, quarantine


def silver_table(valid, facilities):
    """(versions, latest appointments with the clinic's local date): the highest source_sequence wins."""
    versions = valid.dropDuplicates(["appointment_id", "source_sequence"])
    newest = Window.partitionBy("appointment_id").orderBy(F.col("source_sequence").desc())
    latest = versions.withColumn("_r", F.row_number().over(newest)).where("_r = 1").drop("_r")
    zones = facilities.select("facility_code", "timezone")
    dated = (latest.join(zones, "facility_code")
             .withColumn("local_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))))
             .drop("timezone"))
    return versions, dated


def summarize(spark, in_week, facilities, week_start):
    """(weekly_summary: 7 days x 4 clinics x 5 statuses, clinic_week: one row per clinic)."""
    days = spark.createDataFrame([(week_start + dt.timedelta(days=k),) for k in range(7)], "local_date date")
    statuses = spark.createDataFrame([(s,) for s in STATUSES], "status string")
    counts = in_week.groupBy("local_date", "facility_code", "status").agg(F.count("*").alias("appointments"))
    weekly = (days.crossJoin(facilities.select("facility_code")).crossJoin(statuses)
              .join(counts, ["local_date", "facility_code", "status"], "left").fillna(0, ["appointments"]))
    per = in_week.groupBy("facility_code").agg(
        F.count("*").alias("scheduled"), F.countDistinct("patient_id").alias("patients"),
        *[F.sum(F.when(F.col("status") == s, 1).otherwise(0)).alias(s) for s in STATUSES])
    shown = F.col("attended") + F.col("did_not_attend")
    rate = F.round(F.col("did_not_attend").cast("decimal(10,0)") * 100 / shown, 1).cast("decimal(4,1)")
    clinic = (facilities.select("facility_code", "facility_name").join(per, "facility_code", "left")
              .fillna(0, CLINIC_COUNTS).withColumn("dna_rate_pct", F.when(shown > 0, rate))
              .select("facility_code", "facility_name", *CLINIC_COUNTS, "dna_rate_pct"))
    return weekly, clinic


def canonical_text(header, rows, key):
    """The table as sorted CSV text, so the same rows give the same SHA-256 on every platform."""
    body = [",".join("" if v is None else str(v) for v in row) for row in sorted(rows, key=key)]
    return "\n".join([header] + body) + "\n"


def silver_stage(lines, facilities):
    """(silver, quarantine, line counts): validation, then one row per appointment."""
    valid, quarantine = validate(lines, facilities)
    versions, silver = silver_table(valid, facilities)
    stats = {"lines": lines.count(), "valid": valid.count(), "versions": versions.count(), "silver": silver.count()}
    return silver, quarantine, stats


def gold_stage(spark, facilities, silver, quarantine, stats, inputs, week_start, input_prefix):
    """(tables, manifest text, evidence). The manifest has the byte format of Book 1's run-manifest.json."""
    week_end = week_start + dt.timedelta(days=6)
    in_week = silver.where(F.col("local_date").between(F.lit(week_start), F.lit(week_end)))
    weekly, clinic = summarize(spark, in_week, facilities, week_start)
    n_week = in_week.count()
    bad = [tuple(r) for r in quarantine.select("file", "line", "reason", "text").collect()]
    texts = {
        "weekly_summary": canonical_text("local_date,facility_code,status,appointments",
                                         [tuple(r) for r in weekly.collect()], lambda r: r[:3]),
        "clinic_week": canonical_text("facility_code,facility_name," + ",".join(CLINIC_COUNTS) + ",dna_rate_pct",
                                      [tuple(r) for r in clinic.collect()], lambda r: r[0]),
        "quarantine": canonical_text("file,line,reason,text", bad, lambda r: r[:2])}
    outputs = {name: {"rows": text.count("\n") - 1, "sha256": sha256_text(text)} for name, text in texts.items()}
    counts = {"appointments": n_week, "duplicates": stats["valid"] - stats["versions"], "lines": stats["lines"],
              "outside_week": stats["silver"] - n_week,
              "quarantined": {r: sum(1 for b in bad if b[2] == r) for r in REASONS},
              "superseded": stats["versions"] - stats["silver"]}
    manifest = json.dumps({"counts": counts, "inputs": inputs, "outputs": outputs,
                           "week": {"end": week_end.isoformat(), "start": week_start.isoformat()}},
                          sort_keys=True, separators=(",", ":")) + "\n"
    evidence = {"week_start": week_start.isoformat(), "pack": "pack-" + sha256_text(manifest)[:12],
                "manifest_sha256": sha256_text(manifest), "counts": counts, "outputs": outputs, "inputs": inputs,
                "input_prefix": input_prefix, "spark_version": spark.version, "python_version": sys.version.split()[0],
                "session_time_zone": spark.conf.get("spark.sql.session.timeZone")}
    return {"silver": silver, "weekly_summary": weekly, "clinic_week": clinic, "quarantine": quarantine}, manifest, evidence


def build_pack(spark, input_prefix, week_start):
    facilities = read_facilities(spark, input_prefix)
    lines, inputs = read_inputs(spark, input_prefix)
    silver, quarantine, stats = silver_stage(lines, facilities)
    return gold_stage(spark, facilities, silver, quarantine, stats, inputs, week_start, input_prefix)


def write_text(spark, text, path):
    spark.createDataFrame([(text.rstrip("\n"),)], "value string").coalesce(1).write.mode("overwrite").text(path)


def write_pack(spark, tables, manifest, evidence, output_prefix):
    """gold/<pack>/ named after its inputs, so a rerun replaces the same pack instead of adding a second one."""
    base = output_prefix.rstrip("/") + "/" + evidence["pack"]
    for name in ("weekly_summary", "clinic_week", "quarantine"):
        tables[name].coalesce(1).write.mode("overwrite").parquet(base + "/" + name)
    write_text(spark, manifest, base + "/run-manifest")
    evidence["output"] = base


def monday(text):
    day = dt.date.fromisoformat(text)
    if day.weekday() != 0:
        raise argparse.ArgumentTypeError("%s is not a Monday" % text)
    return day
# --- end of the weekly-pack core ---


def save_stage(spark, folder, silver, quarantine, stats, inputs):
    """The stage's two tables, then its record. The record is written last, so it exists only for a complete stage."""
    silver.write.mode("overwrite").parquet(folder + "/silver")
    quarantine.write.mode("overwrite").parquet(folder + "/quarantine")
    write_text(spark, json.dumps({"stats": stats, "inputs": inputs}, sort_keys=True), folder + "/complete")
    # One folder for each execution, so the number of extracts can be counted afterwards.
    write_text(spark, "extract finished", folder + "/executions/" + uuid.uuid4().hex)


def load_stage(spark, folder):
    record = json.loads(spark.read.text(folder + "/complete").first()[0])
    return spark.read.parquet(folder + "/silver"), spark.read.parquet(folder + "/quarantine"), record["stats"], record["inputs"]


def check_environment(target, catalog):
    """The control of F4: the output catalog must belong to the target. It runs before anything is read or written."""
    if not catalog.endswith("_" + target):
        raise SystemExit("REFUSED: target %s does not match catalog %s" % (target, catalog))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Healix weekly pack in two stages")
    parser.add_argument("--stage", choices=["extract", "publish"], required=True)
    parser.add_argument("--week-start", type=monday, required=True)
    parser.add_argument("--input", required=True, help="folder with the extracts and facilities.csv")
    parser.add_argument("--stage-dir", required=True, help="folder for the silver stage of this week and this input")
    parser.add_argument("--output", required=True, help="gold folder")
    parser.add_argument("--evidence", required=True, help="folder for the evidence JSON")
    parser.add_argument("--target", choices=["dev", "prod"], required=True)
    parser.add_argument("--catalog", required=True, help="the output catalog that the deployment resolved")
    parser.add_argument("--environment-check", choices=["on", "off"], required=True)
    args = parser.parse_args(argv)
    if args.environment_check == "on":
        check_environment(args.target, args.catalog)
    spark = get_spark("b2-ch29-weekly-" + args.stage)
    facilities = read_facilities(spark, args.input)
    folder = args.stage_dir.rstrip("/")
    if args.stage == "extract":
        lines, inputs = read_inputs(spark, args.input)
        silver, quarantine, stats = silver_stage(lines, facilities)
        save_stage(spark, folder, silver, quarantine, stats, inputs)
        print("EXTRACTED %d lines, %d appointments" % (stats["lines"], stats["silver"]))
        return
    silver, quarantine, stats, inputs = load_stage(spark, folder)
    tables, manifest, evidence = gold_stage(spark, facilities, silver, quarantine, stats, inputs, args.week_start, args.input)
    write_pack(spark, tables, manifest, evidence, args.output)
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print("PUBLISHED %s sha256=%s" % (evidence["pack"], evidence["manifest_sha256"]))


if __name__ == "__main__":
    main()
