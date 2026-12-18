"""Healix Chapter 14: the joins (the chapter deliverable, part 1).

Reference copy for b1-hx-ch14-ex01 (spec v3), chapter Draft v2 Section 14.5.8.
Withheld from the learner edition until after the exercise. No Spark action, no
Python UDF, and money is never cast to a float. The join key is Chapter 12's
facility_key; this module never re-normalises the clinic code.
"""
from pyspark.sql import functions as F

CLINIC_SCHEMA = "facility_code STRING, facility_name STRING, timezone STRING"
PAYER_SCHEMA = "payer STRING, payer_name STRING, funding STRING"

# Chapter 12's fifteen columns in order, then the four lookup columns (Section 14.5.4; S1).
DERIVED_COLUMNS = ["visit_id", "patient_id", "facility_code", "visit_date", "duration_text", "gross_fee",
                   "discount", "payer", "status", "facility_key", "duration_min", "discount_amt", "net_fee",
                   "fee_band", "is_billable"]
LOOKUP_COLUMNS = ["facility_name", "timezone", "payer_name", "funding"]


def read_reference(spark, path, schema):
    """Define a lookup read: header, enforceSchema=false, the given schema, FAILFAST; no other option."""
    return (spark.read
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .schema(schema)
            .csv(path))


def duplicate_keys(df, key):
    """The keys that appear more than once: columns <key> and rows (an empty result is the proof)."""
    return df.groupBy(key).agg(F.count(F.lit(1)).alias("rows")).filter(F.col("rows") > 1)


def enrich(derived, clinics, payers):
    """Two left joins by column name (facility_key, then payer), then the explicit select."""
    joined = (derived
              .join(clinics, on="facility_key", how="left")
              .join(payers, on="payer", how="left"))
    return joined.select(*DERIVED_COLUMNS, *LOOKUP_COLUMNS)


def summarise_by_funding(enriched):
    """Billable rows, one row per facility_name x funding, one agg of five columns in order."""
    return (
        enriched
        .filter(F.col("is_billable"))
        .groupBy("facility_name", "funding")
        .agg(
            F.count(F.lit(1)).alias("visits"),
            F.countDistinct("patient_id").alias("patients"),
            F.sum("gross_fee").alias("gross"),
            F.sum("discount_amt").alias("discount"),
            F.sum("net_fee").alias("net"),
        )
    )
