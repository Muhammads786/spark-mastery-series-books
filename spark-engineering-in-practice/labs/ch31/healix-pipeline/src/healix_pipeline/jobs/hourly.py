"""The hourly job (Section 31.5.9): read, first delivery, the configured clinics, hourly_counts, write, read back,
manifest. It parses no argument, reads no environment and creates no session: the caller passes both."""
import hashlib
import os

from pyspark.sql import functions as F

from healix_pipeline.contract import EVENT_SCHEMA
from healix_pipeline.manifest import manifest_bytes
from healix_pipeline.transforms import first_delivery, hourly_counts

TABLE = "hourly_status_counts"


def run(spark, cfg):
    """Returns (collected, sha, rows, events_sum): collected is the read-back table as a list of tuples in the
    table's column order (hour_start_utc, hour_local, facility_code, status, events); sha the manifest's SHA-256."""
    events = (spark.read.schema(EVENT_SCHEMA)
              .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
              .json(list(cfg.input_files)))
    kept = first_delivery(events).where(F.col("facility_code").isin(list(cfg.clinics)))
    out = os.path.join(cfg.output_dir, TABLE)
    hourly_counts(kept).write.mode("overwrite").parquet(out)
    back = spark.read.parquet(out)
    collected = [tuple(r) for r in back.collect()]
    ev = back.columns.index("events")
    rows, events_sum = len(collected), sum(r[ev] for r in collected)
    data = manifest_bytes(cfg, rows, events_sum, spark.version)
    with open(os.path.join(cfg.output_dir, "run-manifest.json"), "wb") as fh:
        fh.write(data)
    return collected, hashlib.sha256(data).hexdigest(), rows, events_sum
