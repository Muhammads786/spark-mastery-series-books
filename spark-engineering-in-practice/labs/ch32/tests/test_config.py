"""T04-T18: load_config layer by layer, its refusals, normalisation, and an explicit environment."""
import pytest
from healix_expected import CONF, EIGHT, SIX
from healix_pipeline.config import Config, ConfigError, load_config

ALL3 = ("HX-BLK", "HX-CBD", "HX-PAR")


def cfg(profile, clinics, sp, files, out):
    return Config(profile=profile, app_name="healix-hourly", session_time_zone="UTC", shuffle_partitions=sp,
                  clinics=clinics, input_files=files, output_dir=out)


LAYERS = {
    "a": ("dev", {}, (), cfg("dev", ALL3, 4, SIX, "output/ch31/dev")),
    "b": ("test", {}, (), cfg("test", ALL3, 4, EIGHT, "output/ch31/test")),
    "c": ("test", {"HEALIX_CLINICS": "HX-CBD"}, (), cfg("test", ("HX-CBD",), 4, EIGHT, "output/ch31/test")),
    "d": ("test", {"HEALIX_CLINICS": "HX-CBD"}, ("clinics=HX-PAR,HX-BLK",),
          cfg("test", ("HX-BLK", "HX-PAR"), 4, EIGHT, "output/ch31/test")),
    "e": ("test", {"HEALIX_SHUFFLE_PARTITIONS": "8"}, (), cfg("test", ALL3, 8, EIGHT, "output/ch31/test")),
}
REFUSED = {
    "k1": ("typo", {}, (), "unknown key 'shufle_partitions' in typo.toml"),
    "k2": ("test", {}, ("shuffle_partitions=four",), "shuffle_partitions: expected a positive integer, got 'four'"),
    "k3": ("test", {"HEALIX_CLINICS": "HX-BNE"}, (), "clinics: unknown clinic 'HX-BNE'"),
    "k4": ("test", {}, ("output_dir=/tmp/healix",), "output_dir must be under output/ch31/"),
    "k5": ("prod", {}, (), "no profile 'prod'"),
    "k6": ("test", {}, ("session_time_zone=Australia/Sydney",), "session_time_zone must be UTC"),
    "k7": ("test", {}, ("shuffle_partitions=0",), "shuffle_partitions: expected a positive integer, got '0'"),
    "k9": ("test", {}, ("shuffle=3",), "unknown key 'shuffle' in --set"),
}


@pytest.mark.parametrize("name", sorted(LAYERS))
def test_layers(name):
    profile, environ, sets, expected = LAYERS[name]
    assert load_config(CONF, profile, environ=environ, sets=sets) == expected


@pytest.mark.parametrize("name", sorted(REFUSED))
def test_refused(name, tmp_path):
    profile, environ, sets, message = REFUSED[name]
    conf = CONF
    if name == "k1":
        with open(CONF + "/test.toml", encoding="utf-8") as fh:
            (tmp_path / "typo.toml").write_text(fh.read() + "shufle_partitions = 8\n", encoding="utf-8")
        conf = str(tmp_path)
    with pytest.raises(ConfigError) as err:
        load_config(conf, profile, environ=environ, sets=sets)
    assert str(err.value) == message


def test_clinics_normalised():
    got = load_config(CONF, "test", environ={}, sets=("clinics=HX-PAR,HX-BLK,HX-PAR",))
    assert got.clinics == ("HX-BLK", "HX-PAR")


def test_shell_environment_ignored(monkeypatch):
    monkeypatch.setenv("HEALIX_CLINICS", "HX-CBD")
    assert load_config(CONF, "test", environ={}).clinics == ALL3
