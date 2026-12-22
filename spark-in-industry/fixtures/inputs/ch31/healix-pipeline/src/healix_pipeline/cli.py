"""The console command healix-hourly (Section 31.5.9): arguments, environment, configuration, the contract before
Spark, the session, the job. A bad configuration: one line on standard error and exit 2. A broken contract: exit 1."""
import argparse
import json
import os
import sys

from healix_pipeline.config import ConfigError, load_config
from healix_pipeline.contract import check_lines, check_redeliveries


def make_session(cfg):
    """The job's session: local[2], the configured app name, time zone and shuffle partitions, AQE off."""
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[2]").appName(cfg.app_name)
            .config("spark.sql.session.timeZone", cfg.session_time_zone)
            .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate())


def contract(cfg):
    """check_lines and check_redeliveries over all the configured files together, before Spark. Returns 0 or 1."""
    paths = list(cfg.input_files)
    n, bad = 0, []
    for p in paths:
        with open(p, encoding="utf-8") as fh:
            n += len(fh.read().splitlines())
        try:
            bad.extend((p, b) for b in check_lines(p))
        except ValueError as exc:
            print("CONTRACT FAILED: %s" % exc)
            return 1
    redelivered, conflicts = check_redeliveries(paths)
    print("CONTRACT %d files; %d lines; %d bad lines; %d redelivered; %d conflicts"
          % (len(paths), n, len(bad), redelivered, len(conflicts)))
    if bad:
        p, (i, unknown, missing) = bad[0]
        print("CONTRACT FAILED: %s:%d keys unknown=%s missing=%s" % (os.path.basename(p), i, unknown, missing))
        return 1
    if conflicts:
        p, i, eid, fields, first = conflicts[0]
        print("CONTRACT FAILED: %s:%d %s differs in [%s] from %s"
              % (os.path.basename(p), i, eid, ", ".join(fields), os.path.basename(first)))
        return 1
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(prog="healix-hourly", description="Healix hourly counts (Chapter 31).")
    ap.add_argument("--conf-dir")
    ap.add_argument("--profile")
    ap.add_argument("--set", action="append", default=[], metavar="KEY=VALUE")
    ap.add_argument("--check-config", action="store_true")
    args = ap.parse_args(argv)
    conf_dir = args.conf_dir or os.environ.get("HEALIX_CONF_DIR")
    if not conf_dir:
        print("CONFIG ERROR: no conf dir (--conf-dir or HEALIX_CONF_DIR)", file=sys.stderr)
        return 2
    profile = args.profile or os.environ.get("HEALIX_PROFILE")
    if not profile:
        print("CONFIG ERROR: no profile (--profile or HEALIX_PROFILE)", file=sys.stderr)
        return 2
    try:
        cfg = load_config(conf_dir, profile, os.environ, args.set)
    except ConfigError as exc:
        print("CONFIG ERROR: %s" % exc, file=sys.stderr)
        return 2
    if args.check_config:
        print(json.dumps(cfg.as_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=True))
        return 0
    print("CONFIG profile=%s clinics=%s files=%d shuffle_partitions=%d output_dir=%s"
          % (cfg.profile, ",".join(cfg.clinics), len(cfg.input_files), cfg.shuffle_partitions, cfg.output_dir))
    sys.stdout.flush()
    if contract(cfg) != 0:
        return 1
    sys.stdout.flush()
    from healix_pipeline.jobs import hourly
    spark = make_session(cfg)
    try:
        _, sha, rows, events_sum = hourly.run(spark, cfg)
        print("HOURLY %d rows, total %d" % (rows, events_sum))
        print("WROTE run-manifest.json sha256=%s" % sha)
    finally:
        spark.stop()
    return 0
