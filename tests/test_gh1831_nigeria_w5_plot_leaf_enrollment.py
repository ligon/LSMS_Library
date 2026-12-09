"""Scope of the ordinary Nigeria W5 plot_features owner."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import _OwnedWaveScope
from lsms_library.yaml_utils import load_yaml


NIGERIA = Path(__file__).resolve().parents[1] / "lsms_library/countries/Nigeria"
TABLE = "plot_features"
W5 = "2023-24"


@pytest.fixture
def enrollment(tmp_path, monkeypatch):
    for key in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        monkeypatch.delenv(key, raising=False)
    with (NIGERIA / "_/data_scheme.yml").open() as source:
        registry = load_yaml(source)
    pair = registry["Independent Wave Leaves"][TABLE]
    assert set(pair["scripts"]) == {W5}
    assert TABLE not in registry["Country Fallback Scripts"]
    make = tmp_path / "_/Makefile"
    make.parent.mkdir()
    make.write_bytes((NIGERIA / "_/Makefile").read_bytes())
    script = tmp_path / W5 / "_/plot_features.py"
    script.parent.mkdir(parents=True)
    script.write_bytes((NIGERIA / W5 / "_/plot_features.py").read_bytes())
    model = SimpleNamespace(file_path=tmp_path)
    scope = _OwnedWaveScope(model, TABLE, "fixture-key", pair["make"], pair["scripts"], {})
    wave = SimpleNamespace(country=model, wave_folder=W5)
    return scope, wave, make, script


def test_nigeria_plot_registry_only_pins_the_independent_w5_physical_leaf(enrollment):
    scope, wave, make, script = enrollment
    assert scope.admits(wave, TABLE, script)
    assert not scope.admits(wave, TABLE, NIGERIA / "_/plot_features.py")
    for folder in ("2010-11", "2012-13", "2015-16", "2018-19"):
        earlier = SimpleNamespace(country=wave.country, wave_folder=folder)
        assert not scope.admits(earlier, TABLE, NIGERIA / folder / "_/plot_features.py")
    # The enrollment is for a physical producer, not an independent PH leaf.
    detached_ph = SimpleNamespace(country=wave.country, wave_folder="2024Q1")
    assert not scope.admits(detached_ph, TABLE, script)
    alias = b"../%/_/plot_features.parquet: " b"$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_features.parquet"
    assert alias in make.read_bytes()


@pytest.mark.parametrize("change", ["recipe", "leaf", "makefiles"])
def test_nigeria_w5_plot_owner_declines_changed_build_authority(enrollment, monkeypatch, change):
    scope, wave, make, script = enrollment
    assert scope.admits(wave, TABLE, script)
    if change == "recipe":
        make.write_bytes(make.read_bytes() + b"\nexport UNREVIEWED_RECIPE = yes\n")
    elif change == "leaf":
        script.write_bytes(script.read_bytes() + b"\n# recheck this producer\n")
    else:
        monkeypatch.setenv("MAKEFILES", "unreviewed.mk")
    assert not scope.admits(wave, TABLE, script)
