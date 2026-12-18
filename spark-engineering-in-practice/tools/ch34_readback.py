"""Chapter 34 read-back: the published pack of an output folder, each table read with Spark and printed as its canonical
text's row count and SHA-256 (and, with --text, the canonical text). Used for Section 34.6's predictions. Own session.
    python tools/ch34_readback.py <output folder> [--text clinic_week|weekly_summary|quarantine]
"""
import os
import sys

sys.path.insert(0, os.path.join("labs", "ch34"))
import verify_capstone as v  # noqa: E402


def main(argv):
    out = argv[0]
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    rb = v.readback(spark, out)
    if rb is None:
        print("READBACK no published pack in %s" % out)
        return 1
    print("READBACK pack %s" % rb["pack"])
    print("READBACK weekly_summary rows=%d sha256=%s" % (rb["w_rows"], v.sha_bytes(rb["w_text"].encode())))
    print("READBACK clinic_week rows=%d sha256=%s dna_rate_pct=%s" % (rb["c_rows"], v.sha_bytes(rb["c_text"].encode()), rb["c_types"].get("dna_rate_pct")))
    print("READBACK quarantine rows=%d sha256=%s" % (rb["q_rows"], v.sha_bytes(rb["q_text"].encode())))
    print("READBACK manifest bytes=%d sha256=%s" % (len(rb["manifest"]), v.sha_bytes(rb["manifest"])))
    if "--text" in argv:
        key = {"weekly_summary": "w_text", "clinic_week": "c_text", "quarantine": "q_text"}[argv[argv.index("--text") + 1]]
        sys.stdout.write(rb[key])
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
