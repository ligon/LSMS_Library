"""Only the reviewed Ethiopia plot leaves qualify for ordinary publication."""

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import _OwnedWaveScope
from lsms_library.yaml_utils import load_yaml


ROOT = Path(__file__).resolve().parents[1] / "lsms_library/countries/Ethiopia"
WAVES = ("2011-12", "2013-14", "2015-16", "2018-19", "2021-22")


@pytest.fixture
def enrollment(tmp_path, monkeypatch):
    with (ROOT / "_/data_scheme.yml").open() as source:
        registry = load_yaml(source)["Independent Wave Leaves"]
    record = registry["plot_features"]
    assert set(record["scripts"]) == set(WAVES)
    for name in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        monkeypatch.delenv(name, raising=False)
    make = tmp_path / "_/Makefile"
    make.parent.mkdir()
    make.write_bytes((ROOT / "_/Makefile").read_bytes())
    scope = _OwnedWaveScope(
        SimpleNamespace(file_path=tmp_path), "plot_features",
        "fixture-key", record["make"], record["scripts"], {},
    )
    return scope, make


@pytest.mark.parametrize("visit", WAVES)
def test_only_one_table_is_written_by_each_exact_physical_leaf(enrollment, visit):
    scope, make = enrollment
    script = ROOT / visit / "_/plot_features.py"
    wave = SimpleNamespace(country=scope.country, wave_folder=visit)
    assert scope.admits(wave, "plot_features", script)
    assert not scope.admits(wave, "plot_inputs", script)
    assert not scope.admits(wave, "plot_features", ROOT / "_/plot_features.py")
    tree = ast.parse(script.read_bytes())
    writes = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
              and isinstance(node.func, ast.Name) and node.func.id == "to_parquet"]
    assert len(writes) == 1 and ast.literal_eval(writes[0].args[1]) == "plot_features.parquet"
    assert (b"../%/_/plot_features.parquet: ../%/_/plot_features.py\n"
            b"\t(cd $(@D) && python plot_features.py)\n") in make.read_bytes()


@pytest.mark.parametrize("change", ["recipe", "leaf", "inherited-makefile"])
def test_modified_scope_declines_positive_receipt(enrollment, change, tmp_path, monkeypatch):
    scope, make = enrollment
    wave = SimpleNamespace(country=scope.country, wave_folder=WAVES[-1])
    script = ROOT / WAVES[-1] / "_/plot_features.py"
    assert scope.admits(wave, "plot_features", script)
    if change == "recipe":
        make.write_bytes(make.read_bytes().replace(b"python plot_features.py", b"python -B plot_features.py"))
    elif change == "leaf":
        touched = tmp_path / "plot_features.py"
        touched.write_bytes(script.read_bytes() + b"\n# no longer the enrolled bytes\n")
        script = touched
    else:
        monkeypatch.setenv("MAKEFILES", str(tmp_path / "include.mk"))
    assert not scope.admits(wave, "plot_features", script)
