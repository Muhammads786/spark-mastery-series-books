"""T23, T24: manifest_bytes with Chapter 31's b configuration, 96, 472 and "4.1.1" (Section 32.5.9)."""
import dataclasses
import hashlib

from healix_expected import B_SHA, CONF
from healix_pipeline.config import load_config
from healix_pipeline.manifest import manifest_bytes


def test_manifest_b():
    cfg_b = load_config(CONF, "test", environ={})
    assert hashlib.sha256(manifest_bytes(cfg_b, 96, 472, "4.1.1")).hexdigest() == B_SHA


def test_manifest_canonical():
    cfg_b = load_config(CONF, "test", environ={})
    data = manifest_bytes(dataclasses.replace(cfg_b, output_dir="output/ch31/elsewhere"), 96, 472, "4.1.1")
    assert data == manifest_bytes(cfg_b, 96, 472, "4.1.1")
    assert data.endswith(b"}\n") and b" " not in data and data.count(b"\n") == 1
