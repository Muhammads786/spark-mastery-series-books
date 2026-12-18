"""Chapter 34 reference job: the weekly clinic-attendance pack (chapter Section 34.5).

    python labs/ch34/capstone.py --week-start <YYYY-MM-DD, a Monday> --facilities <facilities.csv> --out <folder> <extract> [<extract> ...]

Standard output: exactly three lines (INPUT, WEEK, PUBLISHED or UNCHANGED), or the one CONTRACT FAILED line (exit 1,
nothing written). Bad arguments: usage on standard error, exit 2, before Spark starts. Importing this file starts nothing.
Session: local[2], spark.sql.session.timeZone UTC. PySpark and the standard library only.
"""
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

USAGE = ("usage: capstone.py --week-start <YYYY-MM-DD, a Monday> --facilities <facilities.csv> --out <folder> "
         "<extract> [<extract> ...]")
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
REASONS = ["columns", "id", "facility", "timestamp", "status", "sequence"]
TS = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
LINES = "file string, line int, text string"
CONTENT = ["patient_id", "facility_code", "scheduled_start_utc", "status"]
WEEKLY_HEADER = "local_date,facility_code,status,appointments"
CLINIC_HEADER = "facility_code,facility_name,scheduled,attended,did_not_attend,cancelled,rescheduled,booked,patients,dna_rate_pct"
QUARANTINE_HEADER = "file,line,reason,text"


def read_lines(spark, paths):
    """Every data line with its file and 1-based line number (the header is line 1), files in name order."""
    rows = []
    for p in sorted(paths, key=os.path.basename):
        with open(p, encoding="utf-8", newline="") as fh:
            text = fh.read().split("\n")
        rows += [(os.path.basename(p), n, t) for n, t in enumerate(text[1:-1], start=2)]
    return spark.createDataFrame(rows, LINES)


def read_facilities(spark, path):
    return spark.read.option("header", True).option("inferSchema", False).csv(path)


def validate(lines, facilities):
    """Returns (valid versions, quarantine). One reason per bad line, the first that applies (rule 2)."""
    codes = [r[0] for r in facilities.select("facility_code").collect()]
    f = F.split("text", ",", -1)
    reason = (F.when(F.size(f) != 7, "columns")
               .when(f[0] == "", "id")
               .when(~f[2].isin(codes), "facility")
               .when(~(f[3].rlike(TS) & f[6].rlike(TS)), "timestamp")
               .when(~f[4].isin(STATUSES), "status")
               .when(~f[5].rlike(r"^\d+$"), "sequence"))
    tagged = lines.withColumn("reason", reason)
    quarantine = tagged.where("reason is not null").select("file", "line", "reason", "text")
    ok = tagged.where("reason is null")
    f = F.split("text", ",", -1)
    valid = ok.select(
        "file", "line",
        f[0].alias("appointment_id"), f[1].alias("patient_id"), f[2].alias("facility_code"),
        f[3].alias("scheduled_text"), f[4].alias("status"),
        F.expr("try_cast(split(text, ',', -1)[5] as bigint)").alias("source_sequence"),
        F.try_to_timestamp(f[3], F.lit(TS_FMT)).alias("scheduled_start_utc"),
        F.try_to_timestamp(f[6], F.lit(TS_FMT)).alias("extracted_at_utc"))
    return valid, quarantine


def contradiction(valid):
    """The first line (by file, then line) whose content differs from the earliest line of its version, or None."""
    w = Window.partitionBy("appointment_id", "source_sequence").orderBy("file", "line")
    first = valid
    for c in ["file", "line"] + CONTENT[:2] + ["scheduled_text", "status"]:
        first = first.withColumn("first_" + c, F.first(c).over(w))
    bad = first.where(
        (F.col("patient_id") != F.col("first_patient_id")) | (F.col("facility_code") != F.col("first_facility_code"))
        | (F.col("scheduled_text") != F.col("first_scheduled_text")) | (F.col("status") != F.col("first_status")))
    row = bad.orderBy("file", "line").limit(1).collect()
    if not row:
        return None
    r = row[0]
    diff = [name for name, a, b in (("patient_id", r["patient_id"], r["first_patient_id"]),
                                    ("facility_code", r["facility_code"], r["first_facility_code"]),
                                    ("scheduled_start_utc", r["scheduled_text"], r["first_scheduled_text"]),
                                    ("status", r["status"], r["first_status"])) if a != b]
    return "CONTRACT FAILED: %s:%d %s sequence %d differs in [%s] from %s:%d" % (
        r["file"], r["line"], r["appointment_id"], r["source_sequence"], ", ".join(diff), r["first_file"], r["first_line"])


def versions_of(valid):
    """One row per (appointment_id, source_sequence). The copy kept carries the latest extracted_at_utc of the copies."""
    keys = ["appointment_id", "source_sequence"]
    return (valid.groupBy(*keys)
                 .agg(F.first("patient_id").alias("patient_id"), F.first("facility_code").alias("facility_code"),
                      F.first("scheduled_start_utc").alias("scheduled_start_utc"), F.first("status").alias("status"),
                      F.max("extracted_at_utc").alias("extracted_at_utc")))


def latest(versions):
    """The appointment is its version with the highest source_sequence (never extracted_at_utc)."""
    w = Window.partitionBy("appointment_id").orderBy(F.col("source_sequence").desc())
    return versions.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")


def local_dates(df, facilities):
    """Adds local_date (date)."""
    zones = facilities.select("facility_code", "timezone")
    hours = F.when(F.col("timezone") == "Australia/Sydney", 11).otherwise(10)
    return (df.join(zones, "facility_code", "left")
              .withColumn("local_date", F.to_date((F.col("scheduled_start_utc").cast("long") + hours * 3600).cast("timestamp")))
              .drop("timezone"))


def summarise(spark, appointments, facilities, week_start):
    """(weekly_summary, clinic_week): the full 7 x 4 x 5 grid and the four clinic rows."""
    days = spark.createDataFrame([(week_start + dt.timedelta(days=k),) for k in range(7)], "local_date date")
    statuses = spark.createDataFrame([(s,) for s in STATUSES], "status string")
    clinics = facilities.select("facility_code")
    grid = days.crossJoin(clinics).crossJoin(statuses)
    counts = appointments.groupBy("local_date", "facility_code", "status").agg(F.count("*").alias("appointments"))
    weekly = (grid.join(counts, ["local_date", "facility_code", "status"], "left")
                  .fillna(0, ["appointments"]).select("local_date", "facility_code", "status", "appointments"))
    per = appointments.groupBy("facility_code").agg(
        F.count("*").alias("scheduled"),
        *[F.sum(F.when(F.col("status") == s, 1).otherwise(0)).alias(s) for s in STATUSES],
        F.countDistinct("patient_id").alias("patients"))
    clinic = (facilities.select("facility_code", "facility_name").join(per, "facility_code", "left")
              .fillna(0, ["scheduled"] + STATUSES + ["patients"]))
    den = F.col("attended") + F.col("did_not_attend")
    rate = F.round(F.col("did_not_attend").cast("decimal(10,0)") * 100 / den, 1).cast("decimal(4,1)")
    clinic = clinic.withColumn("dna_rate_pct", F.when(den > 0, rate))
    clinic = clinic.select("facility_code", "facility_name", "scheduled", "attended", "did_not_attend", "cancelled",
                           "rescheduled", "booked", "patients", "dna_rate_pct")
    for c in ("scheduled", "attended", "did_not_attend", "cancelled", "rescheduled", "booked", "patients"):
        clinic = clinic.withColumn(c, F.col(c).cast("long"))
    return weekly, clinic


def canonical_weekly(rows):
    out = WEEKLY_HEADER + "\n"
    for r in sorted(rows, key=lambda r: (r["local_date"], r["facility_code"], r["status"])):
        out += "%s,%s,%s,%d\n" % (r["local_date"].isoformat(), r["facility_code"], r["status"], r["appointments"])
    return out


def canonical_clinic(rows):
    out = CLINIC_HEADER + "\n"
    for r in sorted(rows, key=lambda r: r["facility_code"]):
        vals = [r["facility_code"], r["facility_name"]] + [str(r[c]) for c in (
            "scheduled", "attended", "did_not_attend", "cancelled", "rescheduled", "booked", "patients")]
        vals.append("" if r["dna_rate_pct"] is None else str(r["dna_rate_pct"]))
        out += ",".join(vals) + "\n"
    return out


def canonical_quarantine(rows):
    out = QUARANTINE_HEADER + "\n"
    for r in sorted(rows, key=lambda r: (r["file"], r["line"])):
        out += "%s,%d,%s,%s\n" % (r["file"], r["line"], r["reason"], r["text"])
    return out


def sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def manifest_bytes(m):
    """Canonical JSON: keys sorted, no spaces, ASCII, a final newline."""
    return (json.dumps(m, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")


def build_manifest(week_start, counts, input_paths, tables):
    inputs = []
    for p in sorted(input_paths, key=os.path.basename):
        with open(p, "rb") as fh:
            data = fh.read()
        inputs.append({"file": os.path.basename(p), "lines": data.count(b"\n") - 1, "sha256": hashlib.sha256(data).hexdigest()})
    end = week_start + dt.timedelta(days=6)
    return {"counts": counts, "inputs": inputs, "outputs": tables,
            "week": {"end": end.isoformat(), "start": week_start.isoformat()}}


def publish(out, name, manifest, tables):
    """Staging folder, rename, then the pointer by os.replace. tables: name -> DataFrame (written as one Parquet file)."""
    os.makedirs(out, exist_ok=True)
    staging = os.path.join(out, ".staging-%d" % os.getpid())
    shutil.rmtree(staging, ignore_errors=True)
    os.makedirs(staging)
    for tname, df in tables.items():
        df.coalesce(1).write.mode("overwrite").parquet(os.path.join(staging, tname))
    with open(os.path.join(staging, "run-manifest.json"), "wb") as fh:
        fh.write(manifest)
    final = os.path.join(out, name)
    if os.path.isdir(final):
        shutil.rmtree(final)
    os.rename(staging, final)
    tmp = os.path.join(out, "CURRENT.tmp")
    with open(tmp, "w", encoding="ascii", newline="") as fh:
        fh.write(name + "\n")
    os.replace(tmp, os.path.join(out, "CURRENT"))


def parse_args(argv):
    """Returns (week_start, facilities, out, extracts) or None after printing the usage (exit code 2)."""
    args = list(argv)
    opts, extracts = {}, []
    i = 0
    while i < len(args):
        a = args[i]
        if a in ("--week-start", "--facilities", "--out"):
            if a in opts or i + 1 >= len(args):
                return None
            opts[a] = args[i + 1]
            i += 2
        elif a.startswith("--"):
            return None
        else:
            extracts.append(a)
            i += 1
    if set(opts) != {"--week-start", "--facilities", "--out"} or not extracts:
        return None
    try:
        week = dt.date.fromisoformat(opts["--week-start"])
    except ValueError:
        return None
    if week.weekday() != 0 or not re.match(r"^\d{4}-\d{2}-\d{2}$", opts["--week-start"]):
        return None
    if not os.path.isfile(opts["--facilities"]) or not all(os.path.isfile(p) for p in extracts):
        return None
    return week, opts["--facilities"], opts["--out"], extracts


def get_spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.master("local[2]").appName("ch34-capstone")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    parsed = parse_args(argv)
    if parsed is None:
        print(USAGE, file=sys.stderr)
        return 2
    week_start, fac_path, out, extracts = parsed
    spark = get_spark()
    facilities = read_facilities(spark, fac_path)
    lines = read_lines(spark, extracts)
    n_lines = lines.count()
    valid, quarantine = validate(lines, facilities)
    bad = contradiction(valid)
    if bad:
        print(bad)
        return 1
    n_quarantined = quarantine.count()
    versions = versions_of(valid).cache()
    n_versions = versions.count()
    n_duplicates = valid.count() - n_versions
    appointments = latest(versions).cache()
    n_appts = appointments.count()
    n_superseded = n_versions - n_appts
    dated = local_dates(appointments, facilities)
    week_end = week_start + dt.timedelta(days=6)
    inweek = dated.where((F.col("local_date") >= F.lit(week_start)) & (F.col("local_date") <= F.lit(week_end))).cache()
    n_in = inweek.count()
    n_out = n_appts - n_in
    assert n_lines == n_quarantined + n_duplicates + n_superseded + n_in + n_out
    weekly, clinic = summarise(spark, inweek, facilities, week_start)
    t_weekly = canonical_weekly(weekly.collect())
    t_clinic = canonical_clinic(clinic.collect())
    qrows = quarantine.collect()
    t_quar = canonical_quarantine(qrows)
    reasons = {r: sum(1 for q in qrows if q["reason"] == r) for r in REASONS}
    counts = {"appointments": n_in, "duplicates": n_duplicates, "lines": n_lines, "outside_week": n_out,
              "quarantined": reasons, "superseded": n_superseded}
    tables = {"clinic_week": {"rows": clinic.count(), "sha256": sha256_text(t_clinic)},
              "quarantine": {"rows": len(qrows), "sha256": sha256_text(t_quar)},
              "weekly_summary": {"rows": weekly.count(), "sha256": sha256_text(t_weekly)}}
    manifest = manifest_bytes(build_manifest(week_start, counts, list(extracts) + [fac_path], tables))
    digest = hashlib.sha256(manifest).hexdigest()
    name = "pack-" + digest[:12]
    print("INPUT %d files; %d lines; %d quarantined; %d duplicates; %d superseded" % (
        len(extracts), n_lines, n_quarantined, n_duplicates, n_superseded))
    print("WEEK %s..%s %d appointments; %d outside the week" % (week_start.isoformat(), week_end.isoformat(), n_in, n_out))
    current = os.path.join(out, "CURRENT")
    if os.path.isfile(current) and open(current, encoding="ascii").read() == name + "\n" and os.path.isdir(os.path.join(out, name)):
        print("UNCHANGED %s sha256=%s" % (name, digest))
        return 0
    publish(out, name, manifest, {"weekly_summary": weekly, "clinic_week": clinic, "quarantine": quarantine})
    print("PUBLISHED %s sha256=%s" % (name, digest))
    return 0


if __name__ == "__main__":
    sys.exit(main())
