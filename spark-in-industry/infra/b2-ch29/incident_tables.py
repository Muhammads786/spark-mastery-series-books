"""Book 2, Chapter 29, platform lab b2-ch29: F1 (contract) and F2 (change feed) on Delta tables (draft v0.12, not run).

    incident_tables.py --incident F1|F2 --phase baseline|inject|recover|negative --files <volume folder> --schema <catalog.schema>

inject carries out the failing load. recover repairs the table and repeats the repair. negative offers the bad input to the control,
which must refuse it. Every phase writes one evidence JSON, also when it then ends with an error on purpose.
"""
import argparse
import hashlib
import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

COLUMNS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence", "extracted_at_utc"]
BATCH = "extract-2026-03-31"
F1_TABLE = ("batch STRING, pos INT, appointment_id STRING, patient_id STRING, facility_code STRING, scheduled_start_utc STRING, "
            "status STRING, source_sequence BIGINT, extracted_at_utc STRING")
F2_COLUMNS = ["appointment_id", "facility_code", "status", "last_seq", "is_deleted"]


def save(spark, args, evidence):
    text = json.dumps(evidence, sort_keys=True)
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(
        "%s/evidence/%s-%s" % (args.files, args.incident.lower(), args.phase))
    print(text)


def digest(rows):
    return hashlib.sha256("\n".join(",".join(str(v) for v in row) for row in rows).encode("utf-8")).hexdigest()


# ---------- F1 ----------
def read_lines(spark, path):
    """(header, lines with their position). The position keeps the delivered order."""
    text = spark.read.option("wholetext", True).text(path)
    parts = text.select(F.posexplode(F.split("value", "\n")).alias("pos", "line")).where("line <> ''")
    return parts.where("pos = 0").first()["line"].split(","), parts.where("pos > 0")


def by_name(header, lines):
    cells = F.split("line", ",", -1)
    return lines.select("pos", *[F.get(cells, F.lit(k)).alias(name) for k, name in enumerate(header)])


def contract_gate(header, lines, contract):
    """Differences between a delivery and the contract, before any row is loaded."""
    names = [c["name"] for c in contract["columns"]]
    whole = [c["name"] for c in contract["columns"] if c["type"] == "bigint" and c["name"] in header]
    data = by_name(header, lines)
    wrong_type = [c for c in whole if data.where(~F.col(c).rlike(r"^\d+$")).count() > 0]
    result = {"missing": sorted(set(names) - set(header)), "new": sorted(set(header) - set(names)), "wrong_type": wrong_type}
    result["decision"] = "REFUSED" if result["missing"] or wrong_type else "ACCEPTED"
    return result


def append(spark, table, frame, offset):
    frame.select(F.lit(BATCH).alias("batch"), (F.col("pos") + F.lit(offset)).cast("int").alias("pos"), *COLUMNS[:5],
                 F.col("source_sequence").cast("bigint").alias("source_sequence"), "extracted_at_utc").write.mode("append").saveAsTable(table)


def f1(spark, args):
    table, held_table = args.schema + ".f1_bronze", args.schema + ".f1_quarantine"
    contract = json.loads("".join(r[0] for r in spark.read.text(args.files + "/F1/data-contract.json", wholetext=True).collect()))
    parts = [args.files + "/F1/delivered/part-%d.csv" % k for k in (1, 2)]
    if args.phase == "baseline":
        header, lines = read_lines(spark, args.files + "/F1/reference.csv")
        spark.sql("CREATE OR REPLACE TABLE %s (%s)" % (table, F1_TABLE))
        gate = contract_gate(header, lines, contract)
        append(spark, table, by_name(header, lines), 0)
        save(spark, args, {"gate": gate, "rows": spark.table(table).count()})
        return
    if args.phase == "inject":
        # The nightly loader of the story: it appends part after part and has no check in front.
        spark.sql("CREATE OR REPLACE TABLE %s (%s)" % (table, F1_TABLE))
        for part in parts:
            header, lines = read_lines(spark, part)
            try:
                append(spark, table, by_name(header, lines), 0)
            except Exception as error:
                save(spark, args, {"failed_part": part.rsplit("/", 1)[1], "rows_loaded": spark.table(table).count(), "error": str(error)[:600]})
                raise
        raise SystemExit("the second part was loaded without an error, so the incident was not reproduced")
    header, lines = read_lines(spark, parts[1])
    gate = contract_gate(header, lines, contract)
    if args.phase == "negative":
        save(spark, args, dict(gate, rows_before_and_after=spark.table(table).count()))
        if gate["decision"] == "REFUSED":
            raise SystemExit("CONTRACT REFUSED: missing %s, wrong type %s" % (gate["missing"], gate["wrong_type"]))
        return
    header_one, lines_one = read_lines(spark, parts[0])
    first = by_name(header_one, lines_one)
    offset = first.count()
    # The reviewed mapping: one rename, one prefix, one column that is recorded and not loaded.
    mapped = (by_name(header, lines).withColumnRenamed("appointment_status", "status")
              .withColumn("delivered_sequence", F.col("source_sequence"))
              .withColumn("source_sequence", F.regexp_extract("delivered_sequence", r"^SEQ-(\d+)$", 1)))
    held = mapped.where("source_sequence = ''")
    resend = spark.read.option("header", True).csv(args.files + "/F1/source-resend.csv").withColumnRenamed("source_sequence", "sent_again")
    fixed = (held.drop("source_sequence").join(resend, "appointment_id").withColumnRenamed("sent_again", "source_sequence"))
    hashes, counts = [], []
    for _ in range(2):  # the second round repeats the recovery and must change nothing
        spark.sql("DELETE FROM %s WHERE batch = '%s'" % (table, BATCH))
        held.select("appointment_id", "delivered_sequence").write.mode("overwrite").saveAsTable(held_table)
        append(spark, table, first, 0)
        append(spark, table, mapped.where("source_sequence <> ''"), offset)
        before_resend = spark.table(table).count()
        append(spark, table, fixed, offset)
        rows = [tuple(r) for r in spark.table(table).where(F.col("batch") == BATCH).orderBy("pos").select(*COLUMNS).collect()]
        text = "\n".join([",".join(COLUMNS)] + [",".join(str(v) for v in r) for r in rows]) + "\n"
        hashes.append(hashlib.sha256(text.encode("utf-8")).hexdigest())
        counts.append([before_resend, len(rows)])
    save(spark, args, {"gate": gate, "rows_part_1": offset, "rows_in_quarantine": spark.table(held_table).count(), "rows_before_resend": counts[0][0],
                       "rows_after_resend": counts[0][1], "extract_sha256": hashes[0], "repeat_unchanged": hashes[0] == hashes[1] and counts[0] == counts[1]})


# ---------- F2 ----------
def load_state(spark, args, table):
    state = spark.read.option("header", True).csv(args.files + "/F2/table-before.csv")
    (state.select("appointment_id", "facility_code", "status", F.col("last_seq").cast("bigint").alias("last_seq"),
                  F.col("is_deleted").cast("boolean").alias("is_deleted"))
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table))


def read_changes(spark, path):
    return (spark.read.option("header", True).csv(path).withColumn("arrival", F.col("arrival").cast("int"))
            .withColumn("source_seq", F.col("source_seq").cast("bigint")).fillna("", ["status"]))


def contradictions(changes):
    """Keys whose changes share a sequence and differ in content: no rule can choose between them."""
    content = F.concat_ws("|", "facility_code", "status", "op")
    return [r["appointment_id"] for r in changes.groupBy("appointment_id", "source_seq").agg(F.countDistinct(content).alias("n"))
            .where("n > 1").orderBy("appointment_id").collect()]


def ordered_apply(spark, changes, table):
    found = contradictions(changes)
    if found:
        raise SystemExit("CONTRADICTION: one sequence with two contents for %s" % ", ".join(found))
    newest = Window.partitionBy("appointment_id").orderBy(F.col("source_seq").desc(), F.col("arrival"))
    changes.withColumn("r", F.row_number().over(newest)).where("r = 1").createOrReplaceTempView("newest_changes")
    spark.sql("""MERGE INTO %s AS t USING newest_changes AS s ON t.appointment_id = s.appointment_id
        WHEN MATCHED AND s.source_seq > t.last_seq AND s.op = 'D' THEN UPDATE SET last_seq = s.source_seq, is_deleted = true
        WHEN MATCHED AND s.source_seq > t.last_seq THEN UPDATE SET facility_code = s.facility_code, status = s.status,
          last_seq = s.source_seq, is_deleted = false
        WHEN NOT MATCHED THEN INSERT (appointment_id, facility_code, status, last_seq, is_deleted)
          VALUES (s.appointment_id, s.facility_code, s.status, s.source_seq, s.op = 'D')""" % table)


def state_of(spark, table):
    return [list(r) for r in spark.table(table).select(*F2_COLUMNS).orderBy("appointment_id").collect()]


def f2(spark, args):
    table = args.schema + ".f2_appointments"
    batch = read_changes(spark, args.files + "/F2/cdc-batch.csv")
    if args.phase == "baseline":
        load_state(spark, args, table)
        save(spark, args, {"rows": spark.table(table).count(), "state": state_of(spark, table)})
    elif args.phase == "inject":
        # The feed's first consumer: the last line that arrives wins, and a delete removes the row.
        last = Window.partitionBy("appointment_id").orderBy(F.col("arrival").desc())
        final = batch.withColumn("r", F.row_number().over(last)).where("r = 1").select("appointment_id", F.col("status").alias("new"), "op")
        result = (spark.table(table).select("appointment_id", "status").join(final, "appointment_id", "full_outer").where("op IS NULL OR op <> 'D'")
                  .select("appointment_id", F.coalesce("new", "status").alias("status")).orderBy("appointment_id"))
        save(spark, args, {"state": [list(r) for r in result.collect()], "run_ended": "without an error"})
    elif args.phase == "recover":
        load_state(spark, args, table)
        ordered_apply(spark, batch, table)
        once = state_of(spark, table)
        ordered_apply(spark, batch, table)
        twice = state_of(spark, table)
        repeated = [r["event_id"] for r in batch.groupBy("event_id").count().where("count > 1").orderBy("event_id").collect()]
        save(spark, args, {"delivered": batch.count(), "distinct_events": batch.select("event_id").distinct().count(), "repeated_events": repeated,
                           "state": once, "state_sha256": digest(once), "replay_unchanged": once == twice})
    else:
        before = state_of(spark, table)
        try:
            ordered_apply(spark, read_changes(spark, args.files + "/F2/contradiction.csv"), table)
        finally:
            save(spark, args, {"table_unchanged": state_of(spark, table) == before})


def main(argv=None):
    parser = argparse.ArgumentParser(description="Incidents F1 and F2")
    parser.add_argument("--incident", choices=["F1", "F2"], required=True)
    parser.add_argument("--phase", choices=["baseline", "inject", "recover", "negative"], required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch29-%s-%s" % (args.incident, args.phase)).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    {"F1": f1, "F2": f2}[args.incident](spark, args)


if __name__ == "__main__":
    main()
