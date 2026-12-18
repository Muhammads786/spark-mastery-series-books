"""Healix Chapter 12: the derivations finance needs (the chapter deliverable).

Reference copy for b1-hx-ch12-ex01 (spec v3), chapter Draft v3 Section 12.5.9.
Withheld from the learner edition until after the exercise. No Spark action and
no Python UDF anywhere in this module: built-in expressions only. Chapter 13
imports it (AMB-HX-73).
"""
from pyspark.sql import functions as F

DERIVED_TYPES = [
    ("facility_key", "string"),
    ("duration_min", "int"),
    ("discount_amt", "decimal(8,2)"),
    ("net_fee", "decimal(9,2)"),
    ("fee_band", "string"),
    ("is_billable", "boolean"),
]


def derive_columns(clean):
    """Append the six derived columns, in order, to the clean rows; the nine source columns stay as read."""
    return (
        clean
        .withColumn("facility_key", F.upper(F.trim(F.col("facility_code"))))
        .withColumn("duration_min", F.col("duration_text").try_cast("int"))
        .withColumn("discount_amt", F.coalesce(F.col("discount"), F.lit(0).cast("decimal(8,2)")))
        .withColumn("net_fee", F.col("gross_fee") - F.col("discount_amt"))
        .withColumn("fee_band",
                    F.when(F.col("net_fee") < 60, "low")
                    .when(F.col("net_fee") < 120, "standard")
                    .otherwise("high"))
        .withColumn("is_billable", F.col("status") == "attended")
    )
