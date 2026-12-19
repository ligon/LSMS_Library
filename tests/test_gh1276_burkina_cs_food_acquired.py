"""Burkina Faso 2021-22 ``food_acquired`` reads both components of the round (GH #1276, R34).

The round is one survey released as two World Bank entries: the panel (6224,
``Data/Panel/``) and the cross-section (6277, ``Data/Cross_Section/``, households
``CS_``-prefixed, the #1244 namespace).  The shared EHCVM unit-weight helpers read one
file per wave, so the wave's ``mapping.py`` runs the panel through them unchanged and
the cross-section through a mirror that is checked, on every build, to reproduce the
shared result on the panel rows exactly (``_check_mirror``).  The panel nsu table is the
one read: the cross-section ships a copy whose table equals the panel's (20,493 rows);
the files differ (measured 2026-12-11).

Config tests need no data; the counts need the held files.
"""
from __future__ import annotations

import importlib.util
import pathlib
import warnings

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root


def _tests_conftest():
    path = pathlib.Path(__file__).with_name("conftest.py")
    spec = importlib.util.spec_from_file_location("lsms_tests_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


requires_s3 = _tests_conftest().requires_s3

COUNTRY = "Burkina_Faso"
WAVE = "2021-22"
ROOT = countries_root() / COUNTRY
CS_FILE = "Cross_Section/s07b_me_bfa2021.dta"
PANEL_FILE = "Panel/s07b_me_bfa2021.dta"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mapping():
    return _load("bfa_2021_mapping_r34", ROOT / WAVE / "_" / "mapping.py")


def _food_spec():
    with open(ROOT / WAVE / "_" / "data_info.yml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["food_acquired"]


def test_the_prefix_is_the_country_prefix(mapping):
    """The wave's literal is burkina_faso.CROSS_SECTION_PREFIX, the #1244 namespace."""
    country = _load("bfa_country_r34", ROOT / "_" / "burkina_faso.py")
    assert mapping._CS_PREFIX == country.CROSS_SECTION_PREFIX == "CS_"
    assert country.cross_section_i(586, 7) == "CS_586007"


def test_food_acquired_reads_both_components_with_the_cs_override():
    spec = _food_spec()
    assert spec["file"][0] == PANEL_FILE
    override = spec["file"][1]
    assert list(override) == [CS_FILE]
    assert override[CS_FILE]["i"] == ["grappe", "menage", {"mapping": "cs_i"}]
    assert len(spec["file"]) == 2


def test_the_unit_weight_table_is_the_panel_copy(mapping):
    from lsms_library.ehcvm import NSU_TABLES
    assert _food_spec()["unit_weights"]["file"] == "Panel/ehcvm_nsu_bfa2021.dta"
    assert NSU_TABLES[COUNTRY]["sources"][WAVE] == PANEL_FILE
    assert mapping.CROSS_SECTION_S07B == CS_FILE


def test_cross_section_rows_are_found_by_prefix(mapping):
    idx = pd.MultiIndex.from_tuples(
        [(WAVE, "586007", "x"), (WAVE, "CS_586007", "x"), (WAVE, pd.NA, "x")],
        names=["t", "i", "j"])
    frame = pd.DataFrame({"Quantity": [1.0, 2.0, 3.0]}, index=idx)
    assert mapping._cross_section_rows(frame).tolist() == [False, True, False]


def test_the_mirror_refuses_a_divergence(mapping, monkeypatch):
    from lsms_library.ehcvm import UnitWeightJoinError
    idx = pd.MultiIndex.from_tuples([(WAVE, "2001", "Riz")], names=["t", "i", "j"])
    served = pd.DataFrame({"Quantity_kg": [1.0]}, index=idx)
    monkeypatch.setattr(mapping, "_with_unit_weights_from",
                        lambda frame, source, report=True: served.assign(Quantity_kg=[2.0]))
    with pytest.raises(UnitWeightJoinError):
        mapping._check_mirror(served, served)
    monkeypatch.setattr(mapping, "_with_unit_weights_from",
                        lambda frame, source, report=True: served.copy())
    mapping._check_mirror(served, served)


# ----------------------------------------------------------------------- data

@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country(COUNTRY).food_acquired(waves=[WAVE])


def _cs(frame):
    return frame.index.get_level_values("i").astype(str).str.startswith("CS_")


@requires_s3
def test_both_components_are_served(served):
    """Counts at the 2026-12-11 build: the panel's rows are those served before."""
    cs = _cs(served)
    assert int((~cs).sum()) == 69_721
    assert int(cs.sum()) == 151_760
    assert served.index.get_level_values("i")[cs].nunique() == 7_133
    assert served.index.is_unique


@requires_s3
def test_the_keys_are_stamped_on_the_cross_section_as_on_the_panel(served):
    from lsms_library.ehcvm import derivation_key, nsu_derivation_key
    cs = served[_cs(served)]
    s = cs.index.get_level_values("s")
    der = cs["Derivation"].astype("string").fillna("")
    purchased = s == "purchased"
    assert der[purchased].str.contains(derivation_key(COUNTRY), regex=False).all()
    assert not der[~purchased].str.contains(derivation_key(COUNTRY), regex=False).any()
    nsu = der.str.contains(nsu_derivation_key(COUNTRY), regex=False)
    assert int(nsu.sum()) == int(cs["Quantity_kg"].notna().sum()) == 119_361
    assert int(purchased.sum()) == 115_211
    assert cs.loc[s == "inkind", "Expenditure"].isna().all()
    assert int((s == "inkind").sum()) == 13_745


@requires_s3
def test_inputs_hold_both_components(served):
    import lsms_library as ll
    from lsms_library.ehcvm import derivation_key
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        raw = ll.Country(COUNTRY).derivation_inputs(derivation_key(COUNTRY), wave=WAVE)
    i = raw.index.get_level_values("i").astype(str)
    assert i.str.startswith("CS_").any() and (~i.str.startswith("CS_")).any()
