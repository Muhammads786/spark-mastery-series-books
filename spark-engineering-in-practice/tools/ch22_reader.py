"""Section 22.6 3d: a second, plain PySpark session with Delta that reads a gold table once a second.

Prints, for each read, the version it read and count() (recorded, nothing checked; RA-4). Before the first
publication the read fails because the path is not yet a Delta table; the failure class is printed.
Stops after --seconds (default 180) or when the file <table>.stop exists.

    python tools/ch22_reader.py output/ch22/scratch/3d/normal/gold/daily_summary [--seconds N]
"""
import os
import sys
import time


def main(argv):
    if not argv or argv[0].startswith("-"):
        sys.stderr.write("usage: ch22_reader.py <gold path> [--seconds N]\n")
        return 2
    path = os.path.abspath(argv[0])
    seconds = int(argv[2]) if len(argv) == 3 and argv[1] == "--seconds" else 180
    sys.path.insert(0, os.path.abspath("."))
    from pyspark.sql import SparkSession
    from tools.delta_jars import checked_jar_paths
    from delta.tables import DeltaTable
    jars = checked_jar_paths()
    spark = (SparkSession.builder.master("local[1]").appName("ch22-3d-reader")
             .config("spark.jars", ",".join(jars))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    seen = []
    end = time.time() + seconds
    try:
        while time.time() < end and not os.path.exists(path + ".stop"):
            try:
                v = DeltaTable.forPath(spark, path).history(1).collect()[0]["version"]
                n = spark.read.format("delta").option("versionAsOf", v).load(path).count()
                print("READ version %d count %d" % (v, n))
                seen.append((v, n))
            except Exception as exc:  # recorded: before the first publication the path is not a table
                print("READ FAILED %s" % exc.__class__.__name__)
            sys.stdout.flush()
            time.sleep(1)
    finally:
        spark.stop()
    print("versions caught (recorded): %s" % sorted(set(seen)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
