"""GH #828 (R6): non-ISA EHCVM food_expenditures(basis='total') coverage disclosure.

Covers the ten non-ISA EHCVM (country, wave) cells added to
``lsms_library._food_expenditure_coverage._REVIEWED_SOURCES``:
Senegal (2018-19, 2021-22), Benin (2018-19, 2021-22), Togo (2018, 2021-22),
Guinea-Bissau (2018-19, 2021-22), and CotedIvoire (2018-19, 2021-22).

Two tiers:
* Offline static, AST/cache-invariance, and synthetic unit tests (all 10 cells,
  using clearly non-numeric prefixed synthetic IDs ``syn_hh_*`` / ``syn_ea_*``).
* ``@pytest.mark.requires_s3`` held-data tests for the same 10 cells at
  acquisition grain, through Country and in a pooled Feature call.
"""
from __future__ import annotations

import ast
from collections import Counter
import inspect
import json
from pathlib import Path
from unittest.mock import patch
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _food_expenditure_coverage as FC
from lsms_library.errors import FoodExpenditureCoverageWarning
from lsms_library.local_tools import countries_root
from tests._held_checks import private_held_check
from tests.released_data import equal_frames, names_no_household

C = ll.Country
F = ll.Feature
KEY = FC.ATTRS_KEY

NONISA_EHCVM_EXPECTED = {
    "Senegal": {
        "2018-19": "2018-19/Data/s07b_me_sen2018.dta",
        "2021-22": "2021-22/Data/s07b_me_sen2021.dta",
    },
    "Benin": {
        "2018-19": "2018-19/Data/s07b_me_ben2018.dta",
        "2021-22": "2021-22/Data/s07b_me_ben2021.dta",
    },
    "Togo": {
        "2018": "2018/Data1/s07b_me_tgo2018.dta",
        "2021-22": "2021-22/Data/s07b_me_tgo2021.dta",
    },
    "Guinea-Bissau": {
        "2018-19": "2018-19/Data/s07b_me_gnb2018.dta",
        "2021-22": "2021-22/Data/s07b_me_gnb2021.dta",
    },
    "CotedIvoire": {
        "2018-19": "2018-19/Data/Menage/s07b_me_CIV2018.dta",
        "2021-22": "2021-22/Data/s07b_me_civ2021.dta",
    },
}
NONISA_EHCVM_CELLS = [
    (country, wave)
    for country, waves in NONISA_EHCVM_EXPECTED.items()
    for wave in waves
]
HELD_WAVES = [(country, tuple(waves)) for country, waves in NONISA_EHCVM_EXPECTED.items()]

# Held-data census expectations: (acquisition_rows, observed_missing_input).
# CotedIvoire 2021-22 withholds 2,722 produced and 2,045 inkind H outlier-replaced
# rows with Quantity=NA (GH #1697), which stay in acquisition_rows without
# inflating observed_missing_input / remaining_unvalued.
HELD_NONPURCHASE_CENSUS = {
    ("Senegal", "2018-19"): {"produced": (10685, 10685), "inkind": (10802, 10802)},
    ("Senegal", "2021-22"): {"produced": (9085, 9085), "inkind": (10912, 10912)},
    ("Benin", "2018-19"): {"produced": (22192, 22192), "inkind": (18645, 18645)},
    ("Benin", "2021-22"): {"produced": (20436, 20436), "inkind": (27522, 27522)},
    ("Togo", "2018"): {"produced": (19170, 19170), "inkind": (10213, 10213)},
    ("Togo", "2021-22"): {"produced": (17794, 17794), "inkind": (10579, 10579)},
    ("Guinea-Bissau", "2018-19"): {"produced": (22726, 22726), "inkind": (13818, 13818)},
    ("Guinea-Bissau", "2021-22"): {"produced": (20263, 20263), "inkind": (14027, 14027)},
    ("CotedIvoire", "2018-19"): {"produced": (43432, 43432), "inkind": (35289, 35289)},
    ("CotedIvoire", "2021-22"): {"produced": (43463, 40741), "inkind": (29050, 27005)},
}


def _syn_row(wave, role, qty, value, *, item="syn-grain", unit="Kg",
             hh="syn_hh_01", ea="syn_ea_01"):
    return (wave, ea, hh, item, unit, role, qty, value)


def _syn_acquired(*rows):
    names = ["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"]
    return pd.DataFrame(rows, columns=names).astype(
        {"Quantity": "float64", "Expenditure": "float64"}).set_index(names[:6])


def _syn_partition(wave):
    return [
        _syn_row(wave, "purchased", 3.0, 60.0, hh="syn_hh_01", ea="syn_ea_01"),
        _syn_row(wave, "produced", 2.0, None, hh="syn_hh_01", ea="syn_ea_01"),
        _syn_row(wave, "inkind", 4.0, None, item="syn-gift",
                 hh="syn_hh_02", ea="syn_ea_01"),
    ]


def _invoke(fn, *args, **kwargs):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = fn(*args, **kwargs)
    return out, caught


def _coverage_warnings(caught):
    return [w for w in caught if issubclass(w.category, FoodExpenditureCoverageWarning)]


@pytest.fixture
def synthetic_reads(monkeypatch):
    """Serve in-memory synthetic acquisitions with prefixed syn_hh_* / syn_ea_* IDs."""
    frames, calls = {}, Counter()

    def load(self, waves, table, **kw):
        calls[self.name, table] += 1
        # A lazy panel lookup can run even with preload_panel_ids=False (#2748).
        if table in ("panel_ids", "updated_ids"):
            return {}
        assert table in ("sample", "cluster_features", "food_acquired"), (self.name, table, waves, kw)
        data = frames[self.name]
        flat = data.index.to_frame(index=False)
        if table == "sample":
            return flat[["t", "i", "v"]].drop_duplicates(["t", "i"]).set_index(
                ["i", "t"]).assign(Region="syn-region")
        if table == "cluster_features":
            return flat[["t", "v"]].drop_duplicates().set_index(
                ["t", "v"]).assign(Region="syn-region")
        if waves is not None:
            data = data.loc[data.index.get_level_values("t").isin(waves)]
        return data.copy()

    monkeypatch.setattr(C, "_aggregate_wave_data", load)
    monkeypatch.setattr(C, "_legacy_can_build", lambda *args: False)
    monkeypatch.setattr(F, "countries", property(lambda self: list(frames)))
    return frames, calls


# ---------------------------------------------------------------------------
# Offline static, config, AST, and 0-cache-hash-movement checks
# ---------------------------------------------------------------------------

def test_nonisa_ehcvm_registry_matches_shipped_bindings_and_producers():
    """All 10 registry entries match wave data_info.yml bindings and live producers."""
    assert set(FC._SOURCE_FILES) == {"Burkina_Faso", "Mali", "Niger"}
    assert set(HELD_NONPURCHASE_CENSUS) == set(NONISA_EHCVM_CELLS)
    croot = countries_root()
    for country, expected_waves in NONISA_EHCVM_EXPECTED.items():
        assert country in FC._REVIEWED_SOURCES
        assert list(FC._REVIEWED_SOURCES[country]) == list(expected_waves)
        cobj = C(country)
        for wave, expected_rel in expected_waves.items():
            assert wave in cobj.waves
            wobj = cobj[wave]
            binding = wobj.resources["food_acquired"]
            resolved_rel = (
                croot / country / wave / "Data" / binding["file"]
            ).resolve().relative_to((croot / country).resolve()).as_posix()
            assert resolved_rel == expected_rel
            assert binding["myvars"]["Produced"] == "s07bq04"
            assert binding["myvars"]["GiftQuantity"] == "s07bq05"
            assert "ProducedValue" not in binding["myvars"]
            assert "GiftValue" not in binding["myvars"]

            # Live producer is mapping.py::food_acquired (not dead Senegal 2018-19 food_acquired.py).
            fn = wobj.formatting_functions["food_acquired"]
            src_rel = Path(inspect.getsourcefile(fn)).resolve().relative_to(
                (croot / country).resolve()).as_posix()
            assert f"{src_rel}::{fn.__name__}" == f"{wave}/_/mapping.py::food_acquired"

            cell = FC._REVIEWED_SOURCES[country][wave]
            assert list(cell) == ["produced", "inkind"]
            for role, field in (("produced", "s07bq04"), ("inkind", "s07bq05")):
                assert json.dumps(cell[role]) == json.dumps({
                    "file": expected_rel,
                    "section": "7B",
                    "quantity_question": "asked",
                    "quantity_field": field,
                    "value_question": "not_asked",
                    "producer": f"{wave}/_/mapping.py::food_acquired",
                    "producer_value": "unvalued",
                })


def test_cotedivoire_cilss_waves_outside_ehcvm_registry():
    """CotedIvoire 1985-89 CILSS waves declare no food_acquired and are outside R6 EHCVM."""
    cilss_waves = ["1985-86", "1986-87", "1987-88", "1988-89"]
    cobj = C("CotedIvoire")
    for wave in cilss_waves:
        assert wave in cobj.waves
        assert wave not in FC._REVIEWED_SOURCES["CotedIvoire"]
        assert "food_acquired" not in cobj[wave].resources


def test_ast_and_build_transforms_have_zero_coverage_coupling():
    """Post-read coverage module never enters _BUILD_TRANSFORMS or wave mapping closures."""
    # 1. Every _BUILD_TRANSFORMS closure is non-empty and never references _food_expenditure_coverage.
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        joined = "\n".join(str(p) for p in parts)
        assert "_food_expenditure_coverage" not in joined, name

    # 2. AST check: none of the 5 countries' wave mapping.py files imports _food_expenditure_coverage.
    croot = countries_root()
    for country, wave in NONISA_EHCVM_CELLS:
        mp = croot / country / wave / "_" / "mapping.py"
        tree = ast.parse(mp.read_text(encoding="utf-8"), filename=str(mp))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)
        assert not any("_food_expenditure_coverage" in m for m in imported), (country, wave)


def test_cache_hashes_invariant_to_reviewed_sources_mutation(monkeypatch, fresh_process_fingerprints):
    """Compare fresh sample and food keys with and without these registry entries."""
    def keys():
        result = {}
        for country in NONISA_EHCVM_EXPECTED:
            cobj = C(country)
            for table in ("sample", "food_acquired"):
                result[country, table] = cobj._table_cache_hash(table, cobj.waves)
                for wave in cobj.waves:
                    if table in cobj[wave].resources:
                        result[country, table, wave] = cobj[wave]._input_hash(table)
        assert all(result.values())
        return result

    before = keys()
    stripped = {
        k: v for k, v in FC._REVIEWED_SOURCES.items() if k not in NONISA_EHCVM_EXPECTED
    }
    monkeypatch.setattr(FC, "_REVIEWED_SOURCES", stripped)
    _build_registry.clear_caches()
    assert keys() == before


# ---------------------------------------------------------------------------
# Offline synthetic unit tests across all 10 non-ISA EHCVM cells
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("country", ["Benin", "Senegal"])
def test_synthetic_reads_allow_only_the_two_lazy_panel_maps(synthetic_reads, country):
    frames, calls = synthetic_reads
    frames[country] = _syn_acquired(*_syn_partition("2021-22"))
    cobj = C(country, preload_panel_ids=False)
    assert cobj.panel_ids == {}
    assert cobj.updated_ids == {}
    assert calls[country, "panel_ids"] and calls[country, "updated_ids"]
    with pytest.raises(AssertionError, match="unexpected_method"):
        cobj._aggregate_wave_data(None, "unexpected_method")


def test_togo_2018_alternate_configuration_has_no_reviewed_source(tmp_path):
    cobj = C("Togo")
    assert set(FC._reviewed_sources(cobj, ["2018"])) == {"2018"}
    with patch.object(C, "file_path", tmp_path / "Togo"):
        assert FC._reviewed_sources(cobj, ["2018"]) == {}


def test_togo_2018_counts_acquisitions_before_grouping_or_sample_weights(synthetic_reads):
    frames, _ = synthetic_reads
    frames["Togo"] = _syn_acquired(
        *_syn_partition("2018"),
        _syn_row("2018", "produced", 3.0, None),  # same acquisition key
        _syn_row("2018", "produced", 5.0, None, hh="syn_hh_02"),
    )
    cobj = C("Togo")
    sample = cobj.sample().assign(weight=[7.0, 11.0])
    with patch.object(cobj, "sample", return_value=sample) as read_sample:
        total, caught = _invoke(cobj.food_expenditures, basis="total")
    read_sample.assert_called()
    assert len(_coverage_warnings(caught)) == 1
    roles = total.attrs[KEY]["Togo"]["2018"]["roles"]
    assert roles["produced"]["acquisition_rows"] == 3
    assert roles["produced"]["remaining_unvalued"] == 3
    assert roles["inkind"]["remaining_unvalued"] == 1


@pytest.mark.parametrize("country,wave", NONISA_EHCVM_CELLS)
def test_synthetic_cell_disclosure_and_default_silence(synthetic_reads, country, wave):
    """Each of the 10 cells warns once on basis='total' and stays silent on default/purchased."""
    frames, _ = synthetic_reads
    frames[country] = _syn_acquired(*_syn_partition(wave))

    # Default and explicit basis='purchased' are silent and check_exact=True identical.
    df_default, w_default = _invoke(C(country).food_expenditures)
    df_purch, w_purch = _invoke(C(country).food_expenditures, basis="purchased")
    pd.testing.assert_frame_equal(df_default, df_purch, check_exact=True)
    assert not _coverage_warnings(w_default)
    assert not _coverage_warnings(w_purch)
    assert KEY not in df_default.attrs
    assert KEY not in df_purch.attrs

    # Explicit basis='total' warns once, attaches attrs, and matches baseline frame exactly.
    df_total, w_total = _invoke(C(country).food_expenditures, basis="total")
    with patch.object(FC, "_reviewed_sources", return_value={}):
        df_base, _ = _invoke(C(country).food_expenditures, basis="total")
    pd.testing.assert_frame_equal(df_total, df_base, check_exact=True)
    warning, = _coverage_warnings(w_total)
    assert f"{country} {wave} produced: 1" in str(warning.message)
    assert f"{country} {wave} inkind: 1" in str(warning.message)

    cell = df_total.attrs[KEY][country][wave]
    assert cell["result"] == "served"
    assert cell["roles"]["produced"]["source"] == FC._REVIEWED_SOURCES[country][wave]["produced"]
    assert cell["roles"]["inkind"]["source"] == FC._REVIEWED_SOURCES[country][wave]["inkind"]
    assert cell["roles"]["produced"]["remaining_unvalued"] == 1
    assert cell["roles"]["inkind"]["remaining_unvalued"] == 1
    # Privacy: no synthetic household/cluster IDs leak into attrs or warning text.
    serialized = json.dumps(df_total.attrs[KEY], allow_nan=False)
    assert "syn_hh_" not in serialized + str(warning.message)
    assert "syn_ea_" not in serialized + str(warning.message)

    # Feature single-country parity.
    fdf, fw = _invoke(F("food_expenditures"), [country], basis="total")
    assert len(_coverage_warnings(fw)) == 1
    assert fdf.attrs[KEY][country][wave] == cell

    # assume_cache_fresh=True must remain silent.
    silent, sw = _invoke(C(country, assume_cache_fresh=True).food_expenditures, basis="total")
    assert KEY not in silent.attrs and not _coverage_warnings(sw)


def test_synthetic_pooled_feature_all_five_nonisa_ehcvm_countries(synthetic_reads):
    """Feature('food_expenditures') discloses all 5 countries / 10 waves in a single warning."""
    frames, _ = synthetic_reads
    for country, expected_waves in NONISA_EHCVM_EXPECTED.items():
        rows = [row for wave in expected_waves for row in _syn_partition(wave)]
        frames[country] = _syn_acquired(*rows)

    countries = list(NONISA_EHCVM_EXPECTED)
    fdf, caught = _invoke(F("food_expenditures"), countries, basis="total")
    warning, = _coverage_warnings(caught)
    assert set(fdf.attrs[KEY]) == set(countries)
    for country, expected_waves in NONISA_EHCVM_EXPECTED.items():
        assert set(fdf.attrs[KEY][country]) == set(expected_waves)
        for wave in expected_waves:
            assert f"{country} {wave} produced: 1" in str(warning.message)

    # Pooled default and purchased remain silent.
    for kw in ({}, {"basis": "purchased"}):
        f0, c0 = _invoke(F("food_expenditures"), countries, **kw)
        assert not _coverage_warnings(c0)
        assert KEY not in f0.attrs


def test_synthetic_civ_withheld_nan_qty_and_gnb_other_role(synthetic_reads):
    """NaN-quantity H-withheld rows (CIV 2021-22) and s='other' rows (GNB 2021-22)."""
    frames, _ = synthetic_reads
    frames["CotedIvoire"] = _syn_acquired(
        _syn_row("2021-22", "purchased", 2.0, 50.0, hh="syn_hh_10"),
        _syn_row("2021-22", "produced", 3.0, None, hh="syn_hh_10"),
        _syn_row("2021-22", "produced", None, None, item="syn-h-withheld", hh="syn_hh_11"),
        _syn_row("2021-22", "inkind", None, None, item="syn-h-withheld", hh="syn_hh_11"),
    )
    civ, civ_w = _invoke(C("CotedIvoire").food_expenditures, waves=["2021-22"], basis="total")
    assert len(_coverage_warnings(civ_w)) == 1
    civ_roles = civ.attrs[KEY]["CotedIvoire"]["2021-22"]["roles"]
    assert civ_roles["produced"]["acquisition_rows"] == 2
    assert civ_roles["produced"]["observed_missing_input"] == 1
    assert civ_roles["produced"]["remaining_unvalued"] == 1
    assert civ_roles["inkind"]["acquisition_rows"] == 1
    assert civ_roles["inkind"]["observed_missing_input"] == 0
    assert civ_roles["inkind"]["remaining_unvalued"] == 0

    frames["Guinea-Bissau"] = _syn_acquired(
        _syn_row("2021-22", "purchased", 2.0, 40.0, hh="syn_hh_20"),
        _syn_row("2021-22", "produced", 2.0, None, hh="syn_hh_20"),
        _syn_row("2021-22", "other", None, None, item="syn-nunca-zero", hh="syn_hh_21"),
    )
    gnb, gnb_w = _invoke(C("Guinea-Bissau").food_expenditures, waves=["2021-22"], basis="total")
    assert len(_coverage_warnings(gnb_w)) == 1
    gnb_roles = gnb.attrs[KEY]["Guinea-Bissau"]["2021-22"]["roles"]
    assert list(gnb_roles) == ["produced", "inkind"]
    assert gnb_roles["produced"]["remaining_unvalued"] == 1
    assert gnb_roles["inkind"]["acquisition_rows"] == 0


# ---------------------------------------------------------------------------
# Held-data tests (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------

def _assert_held_counts(country, coverage):
    assert set(coverage) == set(NONISA_EHCVM_EXPECTED[country])
    for wave, cell in coverage.items():
        expected = HELD_NONPURCHASE_CENSUS[country, wave]
        assert set(cell["roles"]) == set(expected) == {"produced", "inkind"}
        for role, (rows, eligible) in expected.items():
            rec = cell["roles"][role]
            assert rec["acquisition_rows"] == rows > 0
            assert rec["input_value_present"] == 0
            assert rec["observed_missing_input"] == eligible > 0
            assert rec["remaining_unvalued"] == eligible
            assert rec["source"] == FC._REVIEWED_SOURCES[country][wave][role]


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,waves", HELD_WAVES)
@private_held_check
@names_no_household
def test_held_food_acquired_nonpurchase_rows_all_unvalued(country, waves, capfd):
    try:
        _check_food_acquired_nonpurchase_rows_all_unvalued(country, waves)
    finally:
        capfd.readouterr()


def _check_food_acquired_nonpurchase_rows_all_unvalued(country, waves):
    """Independently census positions in served food_acquired before aggregation."""
    cobj = C(country)
    fa, caught = _invoke(cobj.food_acquired, waves=list(waves))
    assert not _coverage_warnings(caught)
    t_vals = fa.index.get_level_values("t")
    s_vals = fa.index.get_level_values("s")
    units = fa.index.get_level_values("u").astype(str).str.strip().str.casefold()
    qty = fa["Quantity"].to_numpy(dtype=float, na_value=np.nan)
    missing = fa["Expenditure"].isna().to_numpy()
    eligible = missing & np.isfinite(qty) & (qty > 0) & (units != "value")

    assert set(t_vals) == set(waves)
    for wave in waves:
        for role in ("produced", "inkind"):
            mask = (t_vals == wave) & (s_vals == role)
            exp_rows, exp_obs = HELD_NONPURCHASE_CENSUS[(country, wave)][role]
            assert int(mask.sum()) == exp_rows
            assert int((mask & ~missing).sum()) == 0
            assert int((mask & eligible).sum()) == exp_obs
    sources = FC._reviewed_sources(cobj, list(waves))
    _assert_held_counts(country, FC._count_coverage(fa, None, sources))


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,waves", HELD_WAVES)
@private_held_check
@names_no_household
def test_held_country_food_expenditures_parity_and_disclosure(country, waves, capfd):
    try:
        _check_country_food_expenditures_parity_and_disclosure(country, waves)
    finally:
        capfd.readouterr()


def _check_country_food_expenditures_parity_and_disclosure(country, waves):
    """Default & purchased stay silent and exact-equal; basis='total' discloses once."""
    df_default, w_default = _invoke(C(country).food_expenditures, waves=list(waves))
    df_purch, w_purch = _invoke(C(country).food_expenditures, waves=list(waves), basis="purchased")
    df_total, w_total = _invoke(C(country).food_expenditures, waves=list(waves), basis="total")

    for delivered in (df_default, df_total):
        assert set(delivered.index.get_level_values("t")) == set(waves)

    # Default and explicit purchased: silent, no coverage attr, check_exact identical.
    assert not _coverage_warnings(w_default)
    assert not _coverage_warnings(w_purch)
    assert KEY not in df_default.attrs
    assert KEY not in df_purch.attrs
    same = equal_frames(df_default, df_purch, check_exact=True)
    assert same

    # Explicit basis='total': warn once, exact frame parity vs unreviewed baseline, exact counts.
    assert len(_coverage_warnings(w_total)) == 1
    assert KEY in df_total.attrs
    with patch.object(FC, "_reviewed_sources", return_value={}):
        df_base, w_base = _invoke(C(country).food_expenditures, waves=list(waves), basis="total")
    assert not _coverage_warnings(w_base)
    assert KEY not in df_base.attrs
    same = equal_frames(df_total, df_base, check_exact=True)
    assert same

    cov = df_total.attrs[KEY][country]
    _assert_held_counts(country, cov)
    assert all(cell["result"] == "served" for cell in cov.values())


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_held_feature_food_expenditures_discloses_nonisa_ehcvm(capfd):
    try:
        _check_feature_food_expenditures_discloses_nonisa_ehcvm()
    finally:
        capfd.readouterr()


def _check_feature_food_expenditures_discloses_nonisa_ehcvm():
    """Feature('food_expenditures') discloses ten waves in one warning."""
    countries = list(NONISA_EHCVM_EXPECTED)
    fdf_total, w_total = _invoke(F("food_expenditures"), countries, basis="total")
    assert len(_coverage_warnings(w_total)) == 1
    index = fdf_total.index
    cells = set(zip(index.get_level_values("country"), index.get_level_values("t")))
    assert cells == set(NONISA_EHCVM_CELLS)
    assert set(fdf_total.attrs[KEY]) == set(countries)
    for country in countries:
        _assert_held_counts(country, fdf_total.attrs[KEY][country])

    fdf_default, w_default = _invoke(F("food_expenditures"), countries)
    assert not _coverage_warnings(w_default)
    assert KEY not in fdf_default.attrs
    same = equal_frames(fdf_default, fdf_total, check_exact=True)
    assert same
