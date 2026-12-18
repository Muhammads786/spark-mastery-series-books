"""Configuration in layers (Sections 31.5.6 and 31.5.7): packaged defaults, the profile file, HEALIX_<KEY>, --set.

A key takes the value of the last layer that sets it. Environment and --set values are text, parsed by the default's
type. Validation and normalisation run once, on the result. Any refusal is a ConfigError with one line of reason.
"""
import dataclasses
import os
import pathlib
import tomllib
from importlib.resources import files

from healix_pipeline.contract import CLINIC_ZONE


class ConfigError(Exception):
    """A configuration the job cannot run with; cli.main prints 'CONFIG ERROR: <reason>' and returns 2."""


@dataclasses.dataclass(frozen=True)
class Config:
    profile: str
    app_name: str
    session_time_zone: str
    shuffle_partitions: int
    clinics: tuple
    input_files: tuple
    output_dir: str

    def as_dict(self):
        """Every field, tuples as lists (the --check-config document)."""
        return {k: list(v) if isinstance(v, tuple) else v for k, v in dataclasses.asdict(self).items()}


def defaults():
    """Layer 1: the packaged defaults, read through importlib.resources (Section 31.5.6)."""
    return tomllib.loads(files("healix_pipeline").joinpath("defaults.toml").read_text(encoding="utf-8"))


def _parse_text(key, text, default):
    """An environment or --set value is text: a whole number for an integer key, comma-separated for a list key."""
    if isinstance(default, bool):
        raise ConfigError("%s: unsupported type" % key)
    if isinstance(default, int):
        t = text.strip()
        if not (t.isascii() and t.lstrip("+-").isdigit()):
            raise ConfigError("%s: expected a positive integer, got '%s'" % (key, text))
        return int(t)
    if isinstance(default, list):
        return [p.strip() for p in text.split(",") if p.strip()]
    return text


def _validate(merged):
    sp = merged["shuffle_partitions"]
    if isinstance(sp, bool) or not isinstance(sp, int) or sp < 1:
        raise ConfigError("shuffle_partitions: expected a positive integer, got '%s'" % (sp,))
    clinics = merged["clinics"]
    if not isinstance(clinics, list) or not all(isinstance(c, str) for c in clinics):
        raise ConfigError("clinics: expected a list of clinic codes")
    if not clinics:
        raise ConfigError("clinics: at least one clinic")
    for c in clinics:
        if c not in CLINIC_ZONE:
            raise ConfigError("clinics: unknown clinic '%s'" % c)
    if merged["session_time_zone"] != "UTC":
        raise ConfigError("session_time_zone must be UTC")
    out = merged["output_dir"]
    if not isinstance(out, str) or not out.startswith("output/ch31/") or ".." in out:
        raise ConfigError("output_dir must be under output/ch31/")
    inputs = merged["input_files"]
    if not isinstance(inputs, list) or not all(isinstance(p, str) for p in inputs):
        raise ConfigError("input_files: expected a list of paths")
    if not inputs:
        raise ConfigError("input_files: at least one file")
    if not isinstance(merged["app_name"], str) or not merged["app_name"]:
        raise ConfigError("app_name: expected a non-empty string")
    merged["clinics"] = sorted(set(clinics))
    return merged


def load_config(conf_dir, profile, environ=None, sets=()):
    """The resolved, validated Config for one run (Section 31.5.6, steps 1-5)."""
    environ = os.environ if environ is None else environ
    base = defaults()
    merged = dict(base)
    path = pathlib.Path(conf_dir) / ("%s.toml" % profile)
    if not path.is_file():
        raise ConfigError("no profile '%s'" % profile)
    prof = tomllib.loads(path.read_text(encoding="utf-8"))
    for k, v in prof.items():
        if k not in base:
            raise ConfigError("unknown key '%s' in %s" % (k, path.name))
        merged[k] = v
    for k in base:
        name = "HEALIX_" + k.upper()
        if name in environ:
            merged[k] = _parse_text(k, environ[name], base[k])
    for item in sets:
        k, sep, v = item.partition("=")
        k = k.strip()
        if not sep:
            raise ConfigError("--set expects key=value, got '%s'" % item)
        if k not in base:
            raise ConfigError("unknown key '%s' in --set" % k)
        merged[k] = _parse_text(k, v, base[k])
    merged = _validate(merged)
    return Config(profile=profile, app_name=merged["app_name"], session_time_zone=merged["session_time_zone"],
                  shuffle_partitions=merged["shuffle_partitions"], clinics=tuple(merged["clinics"]),
                  input_files=tuple(merged["input_files"]), output_dir=merged["output_dir"])
