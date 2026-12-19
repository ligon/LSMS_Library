"""Every Burkina Faso #1742 / #1831 wave-leaf pin names the script it admits.

``Independent Wave Leaves`` in ``Burkina_Faso/_/data_scheme.yml`` pins each
owned leaf by the sha256 of its script and of the operational Make text.  A
pin that no longer matches is not an error anywhere at runtime:
``_OwnedWaveScope.admits`` is False, so that wave quietly leaves the retained
leaf route and its guarded publication and is built through Make instead, with
the same rows.  A docstring-only edit to a leaf script did exactly that to
2021-22 ``crop_production`` (review of GH #1276 R34, finding B1), and no test
noticed.  This one fails on any edit to a pinned script, comments and
docstrings included, until the pin is renewed after the recheck the
``data_scheme.yml`` comment demands.  Config-only: it reads no data.
"""

from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import _OwnedWaveScope, _wave_leaf_make_digest
from lsms_library.local_tools import cached_file_hash
from lsms_library.yaml_utils import load_yaml


ROOT = Path(__file__).resolve().parents[1] / "lsms_library/countries/Burkina_Faso"


def _leaves():
    with (ROOT / "_/data_scheme.yml").open() as source:
        registry = load_yaml(source)["Independent Wave Leaves"]
    return registry


LEAVES = [(table, wave, digest)
          for table, record in _leaves().items()
          for wave, digest in record["scripts"].items()]


def test_the_pinned_leaves_are_the_four_ehcvm_leaves():
    assert sorted((table, wave) for table, wave, _ in LEAVES) == [
        ("crop_production", "2018-19"), ("crop_production", "2021-22"),
        ("plot_features", "2018-19"), ("plot_features", "2021-22")]


@pytest.mark.parametrize("table", sorted(_leaves()))
def test_the_make_pin_is_the_current_operational_makefile(table):
    assert _wave_leaf_make_digest(ROOT / "_/Makefile") == _leaves()[table]["make"]


@pytest.mark.parametrize("table,wave,digest", LEAVES)
def test_each_script_pin_is_the_current_script(table, wave, digest):
    script = ROOT / wave / "_" / f"{table}.py"
    assert cached_file_hash(script) == digest, (
        f"{table} {wave}: the script changed but its pin did not; recheck the "
        f"relative Make leaf and declared inputs, then renew the pin")


@pytest.mark.parametrize("table,wave,digest", LEAVES)
def test_each_pinned_leaf_is_admitted(table, wave, digest, monkeypatch):
    for name in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        monkeypatch.delenv(name, raising=False)
    record = _leaves()[table]
    scope = _OwnedWaveScope(SimpleNamespace(file_path=ROOT), table, "fixture-key",
                            record["make"], record["scripts"], {})
    wave_ = SimpleNamespace(country=scope.country, wave_folder=wave)
    assert scope.admits(wave_, table, ROOT / wave / "_" / f"{table}.py")


@pytest.mark.parametrize("table,wave,digest", LEAVES)
def test_a_docstring_only_edit_leaves_the_route(table, wave, digest, tmp_path, monkeypatch):
    for name in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        monkeypatch.delenv(name, raising=False)
    record = _leaves()[table]
    scope = _OwnedWaveScope(SimpleNamespace(file_path=ROOT), table, "fixture-key",
                            record["make"], record["scripts"], {})
    wave_ = SimpleNamespace(country=scope.country, wave_folder=wave)
    source = (ROOT / wave / "_" / f"{table}.py").read_bytes()
    assert source.startswith(b'"""')
    edited = tmp_path / f"{table}.py"
    edited.write_bytes(source.replace(b'"""', b'"""Edited. ', 1))
    assert not scope.admits(wave_, table, edited)
