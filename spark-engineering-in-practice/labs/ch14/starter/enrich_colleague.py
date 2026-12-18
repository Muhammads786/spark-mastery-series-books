"""Healix Chapter 14: a colleague's joins (b1-hx-ch14-ex02 starter; spec v2 Section 4).

The starter is never edited: copy it to labs/ch14/enrich_fixed.py and fix the copy.
No Spark action, no Python UDF, and money is never cast to a float.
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
    """Two left joins (the clinic, then the payer), then the explicit select."""
    joined = (derived
              .join(clinics, derived.facility_code == clinics.facility_key, "left")
              .join(payers, on="payer", how="left"))
    return joined.select(
        *[derived["facility_key"] if c == "facility_key" else c for c in DERIVED_COLUMNS],
        "facility_name", "timezone", "payer_name", "funding",
    )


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
