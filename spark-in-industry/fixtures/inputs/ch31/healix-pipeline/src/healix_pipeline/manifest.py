"""The run manifest (Section 31.5.8): one canonical line of JSON whose bytes follow from what the run computed."""
import hashlib
import json
import pathlib
from importlib.metadata import version


def _input(path):
    data = pathlib.Path(path).read_bytes()
    return {"lines": len(data.decode("utf-8").splitlines()), "path": path, "sha256": hashlib.sha256(data).hexdigest()}


def manifest_bytes(cfg, rows, events, spark_version):
    """config (without output_dir), inputs, package, result, spark_version; sorted keys, no spaces, ASCII, then \\n."""
    conf = cfg.as_dict()
    conf.pop("output_dir")
    m = {
        "config": conf,
        "inputs": [_input(p) for p in cfg.input_files],
        "package": {"name": "healix-pipeline", "version": version("healix-pipeline")},
        "result": {"events": events, "rows": rows, "table": "hourly_status_counts"},
        "spark_version": spark_version,
    }
    return (json.dumps(m, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")
