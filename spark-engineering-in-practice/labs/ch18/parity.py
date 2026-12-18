"""Healix Chapter 18: DataFrame and SQL parity (the chapter deliverable, part 1).

Reference copy for b1-hx-ch18-ex01 (spec v1), chapter Draft v2 Section 18.5.9.
The DataFrame side reuses the Chapter 17 module labs/ch17/documents.py; the SQL side
re-implements every rule in SQL over the raw documents view (AMB-HX-101).
No Spark action, no Python UDF, no collect; built-in functions only.
"""
from pyspark.sql import functions as F

from documents import daily, lines, split_quarantine, visits

REPORT_COLS = ("facility_code", "visit_date", "visits", "cancelled", "lines", "billed", "quarantined")

REPORT_SQL = """
WITH docs AS (
  SELECT *,
         CASE
           WHEN items IS NULL                                  THEN 'missing_items'
           WHEN exists(items, x -> x.unit_fee IS NULL)         THEN 'item_missing_fee'
           WHEN status = 'completed' AND size(items) = 0       THEN 'completed_without_items'
           WHEN status = 'cancelled' AND size(items) > 0       THEN 'cancelled_with_items'
         END AS reason
  FROM documents
),
kept AS (
  SELECT * FROM docs WHERE reason IS NULL
),
v_day AS (
  SELECT facility_code, visit_date,
         count(*)                                           AS visits,
         count(CASE WHEN status = 'cancelled' THEN 1 END)   AS cancelled,
         sum(size(items))                                   AS lines
  FROM kept
  GROUP BY facility_code, visit_date
),
l_day AS (
  SELECT k.facility_code, k.visit_date,
         sum(CAST(item.qty * item.unit_fee AS DECIMAL(9,2))) AS billed
  FROM kept k
  LATERAL VIEW explode(k.items) t AS item
  GROUP BY k.facility_code, k.visit_date
),
q_day AS (
  SELECT facility_code, visit_date, count(*) AS quarantined
  FROM docs
  WHERE reason IS NOT NULL
  GROUP BY facility_code, visit_date
)
SELECT v.facility_code, v.visit_date, v.visits, v.cancelled, v.lines,
       coalesce(l.billed, CAST(0 AS DECIMAL(19,2))) AS billed,
       coalesce(q.quarantined, 0)                   AS quarantined
FROM v_day v
LEFT JOIN l_day l ON l.facility_code = v.facility_code AND l.visit_date = v.visit_date
LEFT JOIN q_day q ON q.facility_code = v.facility_code AND q.visit_date = v.visit_date
WHERE v.visit_date BETWEEN :first AND :last
"""


def report_df(raw, first, last):
    """The DataFrame side: Chapter 17's functions, the quarantined documents per clinic-day, 0 for none."""
    kept, quarantine = split_quarantine(raw)
    per_day = daily(visits(kept), lines(kept))
    q_day = (raw.join(quarantine, "visit_id", "left_semi")
             .groupBy("facility_code", "visit_date").agg(F.count("*").alias("quarantined")))
    return (per_day.join(q_day, ["facility_code", "visit_date"], "left")
            .withColumn("quarantined", F.coalesce(F.col("quarantined"), F.lit(0).cast("bigint")))
            .filter(F.col("visit_date").between(first, last))
            .select(*REPORT_COLS))


def report_sql(spark, raw, first, last):
    """The SQL side: the raw documents as the temporary view "documents", the week as named parameters."""
    raw.createOrReplaceTempView("documents")
    return spark.sql(REPORT_SQL, args={"first": first, "last": last})


def schema_diff(a, b):
    """Differences of names and simpleString types, position by position (from 1); nullability not compared.

    Each difference is (position, "name:type" in a, "name:type" in b); a difference in the number of
    columns comes first, as ("columns", <columns in a>, <columns in b>). Pure Python; no Spark job.
    """
    fa = ["%s:%s" % (f.name, f.dataType.simpleString()) for f in a.schema.fields]
    fb = ["%s:%s" % (f.name, f.dataType.simpleString()) for f in b.schema.fields]
    out = [] if len(fa) == len(fb) else [("columns", len(fa), len(fb))]
    for i, (x, y) in enumerate(zip(fa, fb), start=1):
        if x != y:
            out.append((i, x, y))
    return out


def compare(a, b):
    """(missing, extra): the rows of a not in b and of b not in a, counted with duplicates. No action."""
    return a.exceptAll(b), b.exceptAll(a)
