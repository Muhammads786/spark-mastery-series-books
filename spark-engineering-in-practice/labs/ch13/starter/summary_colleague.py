"""Healix Chapter 13: a colleague's aggregations (b1-hx-ch13-ex02 starter; spec v1 Section 4).

The starter is never edited: copy it to labs/ch13/summary_fixed.py and fix the copy.
No Spark action, no Python UDF, and money is never cast to a float.
"""
from pyspark.sql import functions as F


def summarise(derived):
    """Billable visits, one row per facility_key x payer, one agg of eight columns."""
    return (
        derived
        .filter(F.col("is_billable"))
        .groupBy(F.col("facility_code").alias("facility_key"), "payer")
        .agg(
            F.count(F.lit(1)).alias("visits"),
            F.countDistinct("patient_id").alias("patients"),
            F.sum("gross_fee").alias("gross"),
            F.sum("discount_amt").alias("discount"),
            F.sum("net_fee").alias("net"),
            F.sum("duration_min").alias("duration_sum"),
            F.count("duration_min").alias("duration_n"),
            F.avg("duration_min").alias("avg_duration"),
        )
    )


def facility_totals(derived):
    """Billable visits, one row per facility_key: visits, patients, gross, discount, net."""
    return (
        derived
        .filter(F.col("is_billable"))
        .groupBy("facility_key")
        .agg(
            F.count(F.lit(1)).alias("visits"),
            F.countDistinct("patient_id").alias("patients"),
            F.sum("gross_fee").alias("gross"),
            F.sum("discount_amt").alias("discount"),
            F.sum("net_fee").alias("net"),
        )
    )


def week_totals(derived):
    """One global agg over all derived rows; money, patients and durations over billable rows only."""
    billable = F.col("is_billable")
    return derived.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_if(billable).alias("billable"),
        F.count_if(~billable).alias("not_billable"),
        F.sum(F.when(billable, F.col("gross_fee"))).alias("gross"),
        F.sum(F.when(billable, F.col("discount_amt"))).alias("discount"),
        F.sum(F.when(billable, F.col("net_fee"))).alias("net"),
        F.countDistinct(F.when(billable, F.col("patient_id"))).alias("patients"),
        F.sum(F.when(billable, F.col("duration_min"))).alias("duration_sum"),
        F.count(F.when(billable, F.col("duration_min"))).alias("duration_n"),
    )
