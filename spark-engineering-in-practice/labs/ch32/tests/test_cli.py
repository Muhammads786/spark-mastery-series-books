"""T01-T03: cli.main's refusals and --check-config, with capsys; every HEALIX_ name cleared first."""
import json
import os

from healix_expected import CONF, EIGHT
from healix_pipeline.cli import main


def clear_healix(monkeypatch):
    for name in list(os.environ):
        if name.startswith("HEALIX_"):
            monkeypatch.delenv(name)


def test_cli_refuses_zero_partitions(monkeypatch, capsys):
    clear_healix(monkeypatch)
    code = main(["--conf-dir", CONF, "--profile", "test", "--set", "shuffle_partitions=0", "--check-config"])
    out, err = capsys.readouterr()
    assert (code, out, err) == (2, "", "CONFIG ERROR: shuffle_partitions: expected a positive integer, got '0'\n")


def test_cli_needs_conf_dir(monkeypatch, capsys):
    clear_healix(monkeypatch)
    code = main(["--profile", "test", "--check-config"])
    out, err = capsys.readouterr()
    assert (code, err) == (2, "CONFIG ERROR: no conf dir (--conf-dir or HEALIX_CONF_DIR)\n")


def test_cli_check_config(monkeypatch, capsys):
    clear_healix(monkeypatch)
    code = main(["--conf-dir", CONF, "--profile", "test", "--check-config"])
    out, err = capsys.readouterr()
    assert (code, err) == (0, "")
    assert json.loads(out) == {"app_name": "healix-hourly", "clinics": ["HX-BLK", "HX-CBD", "HX-PAR"],
                               "input_files": list(EIGHT), "output_dir": "output/ch31/test", "profile": "test",
                               "session_time_zone": "UTC", "shuffle_partitions": 4}
