"""Book 2, Chapter 20, platform lab b2-ch20: turns AWS Glue job parameters into the arguments of the unchanged healix_job.py (draft v0.11, not run).

Glue passes parameters by name (--WEEK_START, --INPUT_PREFIX, --OUTPUT_PREFIX). healix_job.py knows nothing about Glue.
"""
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

import healix_job

NAMES = ["WEEK_START", "INPUT_PREFIX", "OUTPUT_PREFIX", "EVIDENCE_PREFIX", "CATALOG_DATABASE"]


def register(spark, database, table, location):
    """Register a published Parquet folder in the Glue Data Catalog, replacing an older registration."""
    spark.sql("DROP TABLE IF EXISTS %s.%s" % (database, table))
    spark.sql("CREATE TABLE %s.%s USING PARQUET LOCATION '%s'" % (database, table, location))
    return spark.table("%s.%s" % (database, table)).count()


def main():
    options = getResolvedOptions(sys.argv, NAMES)
    output = options["OUTPUT_PREFIX"].rstrip("/")
    evidence = healix_job.run(["--week-start", options["WEEK_START"], "--input", options["INPUT_PREFIX"],
                               "--output", output, "--evidence", options["EVIDENCE_PREFIX"]])
    spark = SparkSession.builder.getOrCreate()
    rows = {name: register(spark, options["CATALOG_DATABASE"], name, evidence["output"] + "/" + folder)
            for name, folder in (("weekly_pack", "weekly_summary"), ("quarantine", "quarantine"))}
    print("REGISTERED %s" % rows)


if __name__ == "__main__":
    main()
