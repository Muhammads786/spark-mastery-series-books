"""The defect plugin (Section 32.5.8): for one pytest run, replace one function of the installed healix-pipeline
with a copy that has one known mistake, in every healix_pipeline module that holds that name. Nothing is written to
the installed package.
    PYTHONPATH=labs/ch32/defects python -m pytest -c labs/ch32/pytest.ini labs/ch32/tests -p healix_defects --defect m1
m1 first_delivery keeps the latest delivery; m2 hourly_counts labels windows in UTC; m3 load_config applies the
environment after --set; m4 clinics kept as given; m5 shuffle_partitions not checked to be at least 1 (m4 and m5
replace load_config's validation step, config._validate, which load_config calls); m6 manifest_bytes with Python's
default JSON separators.
"""
import importlib
import json
import os
import pathlib
import sys
import tomllib

DEFECTS = ("m1", "m2", "m3", "m4", "m5", "m6")
MODULES = ("healix_pipeline.config", "healix_pipeline.cli", "healix_pipeline.contract",
           "healix_pipeline.transforms", "healix_pipeline.manifest", "healix_pipeline.jobs.hourly")


def pytest_addoption(parser):
    parser.addoption("--defect", choices=DEFECTS, default=None, help="plant one known defect (m1 ... m6)")


def _m1():
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    def first_delivery(events):
        w = Window.partitionBy("event_id").orderBy(F.col("emitted_at_utc").desc())
        return events.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")
    return "first_delivery", first_delivery


def _m2():
    from pyspark.sql import functions as F

    def hourly_counts(events):
        w = F.window("event_time_utc", "1 hour")
        return (events.groupBy(w.alias("w"), "facility_code", "status")
                .agg(F.count(F.lit(1)).alias("events"))
                .select(F.col("w.start").alias("hour_start_utc"),
                        F.date_format(F.col("w.start"), "yyyy-MM-dd HH:mm").alias("hour_local"),
                        "facility_code", "status", "events"))
    return "hourly_counts", hourly_counts


def _m3():
    c = importlib.import_module("healix_pipeline.config")

    def load_config(conf_dir, profile, environ=None, sets=()):
        environ = os.environ if environ is None else environ
        base = c.defaults()
        merged = dict(base)
        path = pathlib.Path(conf_dir) / ("%s.toml" % profile)
        if not path.is_file():
            raise c.ConfigError("no profile '%s'" % profile)
        for k, v in tomllib.loads(path.read_text(encoding="utf-8")).items():
            if k not in base:
                raise c.ConfigError("unknown key '%s' in %s" % (k, path.name))
            merged[k] = v
        for item in sets:                       # the defect: --set first ...
            k, sep, v = item.partition("=")
            k = k.strip()
            if not sep:
                raise c.ConfigError("--set expects key=value, got '%s'" % item)
            if k not in base:
                raise c.ConfigError("unknown key '%s' in --set" % k)
            merged[k] = c._parse_text(k, v, base[k])
        for k in base:                          # ... then the environment, which now wins
            name = "HEALIX_" + k.upper()
            if name in environ:
                merged[k] = c._parse_text(k, environ[name], base[k])
        merged = c._validate(merged)
        return c.Config(profile=profile, app_name=merged["app_name"], session_time_zone=merged["session_time_zone"],
                        shuffle_partitions=merged["shuffle_partitions"], clinics=tuple(merged["clinics"]),
                        input_files=tuple(merged["input_files"]), output_dir=merged["output_dir"])
    return "load_config", load_config


def _validate_copy(normalise, check_min):
    c = importlib.import_module("healix_pipeline.config")

    def _validate(merged):
        sp = merged["shuffle_partitions"]
        if isinstance(sp, bool) or not isinstance(sp, int) or (check_min and sp < 1):
            raise c.ConfigError("shuffle_partitions: expected a positive integer, got '%s'" % (sp,))
        clinics = merged["clinics"]
        if not isinstance(clinics, list) or not all(isinstance(x, str) for x in clinics):
            raise c.ConfigError("clinics: expected a list of clinic codes")
        if not clinics:
            raise c.ConfigError("clinics: at least one clinic")
        for x in clinics:
            if x not in c.CLINIC_ZONE:
                raise c.ConfigError("clinics: unknown clinic '%s'" % x)
        if merged["session_time_zone"] != "UTC":
            raise c.ConfigError("session_time_zone must be UTC")
        out = merged["output_dir"]
        if not isinstance(out, str) or not out.startswith("output/ch31/") or ".." in out:
            raise c.ConfigError("output_dir must be under output/ch31/")
        inputs = merged["input_files"]
        if not isinstance(inputs, list) or not all(isinstance(p, str) for p in inputs):
            raise c.ConfigError("input_files: expected a list of paths")
        if not inputs:
            raise c.ConfigError("input_files: at least one file")
        if not isinstance(merged["app_name"], str) or not merged["app_name"]:
            raise c.ConfigError("app_name: expected a non-empty string")
        merged["clinics"] = sorted(set(clinics)) if normalise else list(clinics)
        return merged
    return "_validate", _validate


def _m6():
    m = importlib.import_module("healix_pipeline.manifest")
    from importlib.metadata import version

    def manifest_bytes(cfg, rows, events, spark_version):
        conf = cfg.as_dict()
        conf.pop("output_dir")
        doc = {"config": conf, "inputs": [m._input(p) for p in cfg.input_files],
               "package": {"name": "healix-pipeline", "version": version("healix-pipeline")},
               "result": {"events": events, "rows": rows, "table": "hourly_status_counts"},
               "spark_version": spark_version}
        return (json.dumps(doc, sort_keys=True, ensure_ascii=True) + "\n").encode("ascii")
    return "manifest_bytes", manifest_bytes


MAKERS = {"m1": _m1, "m2": _m2, "m3": _m3, "m4": lambda: _validate_copy(False, True),
          "m5": lambda: _validate_copy(True, False), "m6": _m6}


def pytest_configure(config):
    defect = config.getoption("--defect")
    if not defect:
        return
    mods = [importlib.import_module(n) for n in MODULES]
    name, bad = MAKERS[defect]()
    real = getattr(importlib.import_module("healix_pipeline.config" if name in ("load_config", "_validate") else
                                           "healix_pipeline.transforms" if name in ("first_delivery", "hourly_counts")
                                           else "healix_pipeline.manifest"), name)
    replaced = []
    for mod in mods:
        if getattr(mod, name, None) is real:
            setattr(mod, name, bad)
            replaced.append(mod.__name__)
    print("DEFECT %s: %s replaced in %s" % (defect, name, ", ".join(replaced)), file=sys.stderr)
    config.healix_defect = (defect, name, replaced)


def pytest_report_header(config):
    d = getattr(config, "healix_defect", None)
    if d:
        return "planted defect %s: %s replaced in %s" % (d[0], d[1], ", ".join(d[2]))
