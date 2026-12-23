"""Niger's reviewed physical plot leaves.

Until GH #2187 (2026-12-21) only the two EHCVM visits were enrolled and the
ECVMA visits were refused; since then all four visits have a reviewed
Section 1 / s16a producer and all four are enrolled.  The country compiler is
never a leaf.
"""

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import _OwnedWaveScope
from lsms_library.yaml_utils import load_yaml


ROOT = Path(__file__).resolve().parents[1] / "lsms_library/countries/Niger"
WAVES = ("2011-12", "2014-15", "2018-19", "2021-22")


@pytest.fixture
def enrollment(tmp_path, monkeypatch):
    with (ROOT / "_/data_scheme.yml").open() as source:
        record = load_yaml(source)["Independent Wave Leaves"]["plot_features"]
    assert set(record["scripts"]) == set(WAVES)
    for name in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        monkeypatch.delenv(name, raising=False)
    make = tmp_path / "_/Makefile"
    make.parent.mkdir()
    make.write_bytes((ROOT / "_/Makefile").read_bytes())
    scope = _OwnedWaveScope(SimpleNamespace(file_path=tmp_path), "plot_features",
                            "fixture-key", record["make"], record["scripts"], {})
    return scope, make


@pytest.mark.parametrize("visit", WAVES)
def test_every_physical_plot_leaf_is_admitted(enrollment, visit):
    scope, make = enrollment
    script = ROOT / visit / "_/plot_features.py"
    wave = SimpleNamespace(country=scope.country, wave_folder=visit)
    assert scope.admits(wave, "plot_features", script)
    assert not scope.admits(wave, "plot_features", ROOT / "_/plot_features.py")
    writes = [n for n in ast.walk(ast.parse(script.read_bytes())) if isinstance(n, ast.Call)
              and isinstance(n.func, ast.Name) and n.func.id == "to_parquet"]
    assert len(writes) == 1 and ast.literal_eval(writes[0].args[1]) == "plot_features.parquet"
    assert b"../%/_/plot_features.parquet: ../%/_/plot_features.py\n\t(cd $(@D) && python plot_features.py)\n" in make.read_bytes()


@pytest.mark.parametrize("change", ["recipe", "leaf", "inherited-makefile"])
def test_unreviewed_build_does_not_receive_the_plot_owner(enrollment, change, tmp_path, monkeypatch):
    scope, make = enrollment
    wave = SimpleNamespace(country=scope.country, wave_folder=WAVES[-1])
    script = ROOT / WAVES[-1] / "_/plot_features.py"
    assert scope.admits(wave, "plot_features", script)
    if change == "recipe":
        make.write_bytes(make.read_bytes().replace(b"python plot_features.py", b"python -B plot_features.py"))
    elif change == "leaf":
        touched = tmp_path / "plot_features.py"
        touched.write_bytes(script.read_bytes() + b"\n# changed script bytes\n")
        script = touched
    else:
        monkeypatch.setenv("MAKEFILES", str(tmp_path / "include.mk"))
    assert not scope.admits(wave, "plot_features", script)
