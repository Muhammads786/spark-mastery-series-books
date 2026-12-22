"""Book 2, Chapter 10, platform lab b2-ch10: what the job's own identity can and cannot do (draft v0.11, not run).

    probe.py --read-table <table> --denied-table <table> --evidence <evidence folder>
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def attempt(action):
    """Run one action and report the outcome; only a permission error counts as denied."""
    try:
        return {"allowed": True, "denied": False, "result": action(), "message": ""}
    except Exception as error:  # the message is the evidence, so every error is recorded and none is hidden
        text = str(error).splitlines()[0][:500]
        refused = any(word in str(error).upper() for word in ("PERMISSION", "INSUFFICIENT_PRIVILEGES", "ACCESS DENIED"))
        return {"allowed": False, "denied": refused, "result": None, "message": text}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Permission probe")
    parser.add_argument("--read-table", required=True)
    parser.add_argument("--denied-table", required=True)
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch10-probe").getOrCreate()
    evidence = {
        "principal": spark.sql("SELECT current_user()").first()[0],
        "read": attempt(lambda: spark.table(args.read_table).count()),
        "denied_action": attempt(lambda: spark.table(args.denied_table).select(F.col("*")).limit(1).count())}
    spark.createDataFrame([(json.dumps(evidence, sort_keys=True),)], "value string").coalesce(1).write.mode(
        "overwrite").text(args.evidence)
    print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
