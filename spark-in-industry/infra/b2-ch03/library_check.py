"""Book 2, Chapter 3, platform lab b2-ch03: imports a library that was installed from a volume and tries one outbound request (draft v0.11, not run).
"""
import argparse
import json
import urllib.request

import healix_rules
from pyspark.sql import SparkSession


def outbound(url):
    """Try one HTTPS request. Both outcomes are valid evidence: they show the workspace's network setting."""
    try:
        with urllib.request.urlopen(url, timeout=15) as reply:
            return {"target": url, "result": "reached", "detail": "HTTP %d" % reply.status}
    except OSError as error:
        return {"target": url, "result": "not reached", "detail": str(error)[:300]}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Library and egress check")
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch03-library-check").getOrCreate()
    evidence = {"library_version": healix_rules.__version__, "library_file": healix_rules.__file__,
                "dna_rate_check": healix_rules.dna_rate_pct(28, 6), "outbound": outbound("https://pypi.org/simple/")}
    spark.createDataFrame([(json.dumps(evidence, sort_keys=True),)], "value string").coalesce(1).write.mode(
        "overwrite").text(args.evidence)
    print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
