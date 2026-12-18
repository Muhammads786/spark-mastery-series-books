"""Healix Chapter 13: revenue by clinic and payer (the chapter deliverable, part 1).

Reference copy for b1-hx-ch13-ex01 (spec v3), chapter Draft v3 Section 13.5.7.
Withheld from the learner edition until after the exercise. No Spark action, no
Python UDF, and money is never cast to a float: every aggregate is built in.
The key is the Chapter 12 facility_key; this module never re-normalises it.
"""
from pyspark.sql import functions as F


def summarise(derived):
    """Billable visits, one row per facility_key x payer, one agg of eight columns."""
    return (
        derived
        .filter(F.col("is_billable"))
        .groupBy("facility_key", "payer")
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
