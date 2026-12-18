"""Chapter 17 reference module (chapter Draft v2 Section 17.5.9; b1-hx-ch17-ex01 v2 BR-1...BR-7).

Built-in functions only: no action, no Python UDF, no collect. The lambdas given to
F.exists are translated into Spark higher-order functions; nothing runs in Python.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DateType, DecimalType, IntegerType, StringType, StructField, StructType

ITEM_SCHEMA = StructType([
    StructField("line_no", IntegerType()),
    StructField("service_code", StringType()),
    StructField("qty", IntegerType()),
    StructField("unit_fee", DecimalType(7, 2)),
])
DOC_SCHEMA = StructType([
    StructField("visit_id", StringType()),
    StructField("facility_code", StringType()),
    StructField("visit_date", DateType()),
    StructField("status", StringType()),
    StructField("patient", StructType([
        StructField("patient_id", StringType()),
        StructField("postcode", StringType()),
    ])),
    StructField("items", ArrayType(ITEM_SCHEMA)),
])


def read_documents(spark, path):
    """The declared nested schema and FAILFAST; no other option (fields are matched by name)."""
    return spark.read.schema(DOC_SCHEMA).option("mode", "FAILFAST").json(path)


def split_quarantine(raw):
    """Return (kept, quarantine): one reason per document from an ordered when, first match wins."""
    reason = (F.when(F.col("items").isNull(), "missing_items")
              .when(F.exists("items", lambda x: x["unit_fee"].isNull()), "item_missing_fee")
              .when((F.col("status") == "completed") & (F.size("items") == 0), "completed_without_items")
              .when((F.col("status") == "cancelled") & (F.size("items") > 0), "cancelled_with_items"))
    flagged = raw.withColumn("reason", reason)
    kept = flagged.filter(F.col("reason").isNull()).drop("reason")
    quarantine = flagged.filter(F.col("reason").isNotNull()).select("visit_id", "reason")
    return kept, quarantine


def visits(kept):
    """One row per kept document, no flattening; item_count = size(items)."""
    return kept.select("visit_id", "facility_code", "visit_date", "status",
                       F.col("patient.patient_id").alias("patient_id"), F.col("patient.postcode").alias("postcode"),
                       F.size("items").alias("item_count"))


def lines(kept):
    """One row per billed line: explode (a document with an empty list has no line)."""
    return (kept.select("visit_id", "facility_code", "visit_date", F.explode("items").alias("item"))
            .select("visit_id", "facility_code", "visit_date", "item.line_no", "item.service_code", "item.qty",
                    "item.unit_fee",
                    (F.col("item.qty") * F.col("item.unit_fee")).cast("decimal(9,2)").alias("line_amount")))


def daily(visits_df, lines_df):
    """Each grain aggregated to (facility_code, visit_date) first, then left-joined from the visits side."""
    v_day = visits_df.groupBy("facility_code", "visit_date").agg(
        F.count("*").alias("visits"),
        F.count(F.when(F.col("status") == "cancelled", 1)).alias("cancelled"),
        F.sum("item_count").alias("lines"))
    l_day = lines_df.groupBy("facility_code", "visit_date").agg(F.sum("line_amount").alias("billed"))
    per_day = v_day.join(l_day, ["facility_code", "visit_date"], "left")
    return per_day.select("facility_code", "visit_date", "visits", "cancelled", "lines",
                          F.coalesce(F.col("billed"), F.lit(0).cast("decimal(19,2)")).alias("billed"))
