"""Ethiopia ``crop_production`` serves the wave's own crop code -- GH #2133.

``harmonize_crop`` folds KALE 56, SPINACH 69 and CABBAGE 52 onto one Preferred
Label, ``Leafy Greens``, and the WB ``Crop_CF`` files give kale and spinach
DIFFERENT factors on the Esir units.  Keyed on ``(t, j, u)`` the loader could
only drop those 10 keys (GH #852).  Ruling A3: serve the native code as an
optional column ``crop_code``, and key the shipped table on it, so each crop
keeps its own factor.  Cabbage has no Esir factor and must not borrow one.

Two tiers: config and synthetic (no microdata), and ``requires_s3`` tests of
the served table and the real loader.
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root
from lsms_library.transformations import (
    SHIPPED_FACTOR_JOIN_LEVELS,
    harvest_kg_factors,
)

ROOT = countries_root() / "Ethiopia"
KALE, SPINACH, CABBAGE = 56, 69, 52
#: Positive §9 harvests that gain a shipped kilogram from the code-keyed table,
#: by wave, measured on a cold build (2026-12-21); the issue's own count at
#: abfa47f9b was 503 / 650 / 321 / 339 = 1,813.
GAINED = {"2013-14": 503, "2015-16": 650, "2018-19": 321, "2021-22": 339}


@pytest.fixture(scope="module")
def eth():
    """Import ``Ethiopia/_/ethiopia.py`` as a module, wherever the tree is."""
    path = ROOT / "_" / "ethiopia.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("ethiopia_2133_test", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------

class _SchemeLoader(yaml.SafeLoader):
    """SafeLoader that handles the ``!make`` tag used in data_scheme.yml."""


_SchemeLoader.add_constructor("!make", lambda loader, node: {"__make__": True})


def test_the_column_is_declared_optional_in_both_schemas():
    with open(ROOT / "_" / "data_scheme.yml", encoding="utf-8") as f:
        scheme = yaml.load(f, Loader=_SchemeLoader)["Data Scheme"]["crop_production"]
    assert scheme["crop_code"] == {"type": "int", "optional": True}
    with open(countries_root().parent / "data_info.yml", encoding="utf-8") as f:
        canon = yaml.safe_load(f)["Columns"]["crop_production"]["crop_code"]
    assert canon["type"] == "int" and canon["optional"] is True


def test_the_code_is_a_shipped_join_level():
    assert "crop_code" in SHIPPED_FACTOR_JOIN_LEVELS


# ---------------------------------------------------------------------------
# synthetic: the builder serves the code; the join keeps each crop's factor
# ---------------------------------------------------------------------------

W13 = dict(hhid="household_id", holder_id="holder_id", parcel_id="parcel_id",
           field_id="field_id", crop_code="crop_code", quantity="qty",
           s_crop_code="crop_code", s_sold_flag="sold", s_qty="sqty", s_value="sval")


def test_every_row_carries_the_code_it_was_decoded_from(eth):
    """Kale, spinach and cabbage on one farm, plus a sale that goes Farm-level."""
    harvest = pd.DataFrame(
        [("HH", "H", 1, 1, KALE, 4.0), ("HH", "H", 1, 1, SPINACH, 2.0),
         ("HH", "H", 1, 2, CABBAGE, 3.0), ("HH", "H", 1, 3, 2, 50.0),
         ("HH", "H", 1, 4, 2, 60.0)],
        columns=["household_id", "holder_id", "parcel_id", "field_id", "crop_code", "qty"])
    sale = pd.DataFrame([("HH", "H", 2, 1, 10.0, 100.0)],
                        columns=["household_id", "holder_id", "crop_code", "sold", "sqty", "sval"])
    units = pd.Series(["119. Esir (Medium)"] * 3 + ["1. Kilogram"] * 2, dtype=object)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        got = eth.crop_production_for_wave("2015-16", harvest, None, sale, W13,
                                           unit_labels=units)
    assert str(got["crop_code"].dtype) == "Int64"
    cols = list(got.columns)   # after the row's measures and keys, before the §9-line columns
    assert cols[cols.index("crop_code") - 1] in ("perennial", "Derivation")
    flat = got.reset_index()
    leafy = flat[flat["j"] == "Leafy Greens"]
    assert sorted(leafy["crop_code"].tolist()) == [CABBAGE, KALE, SPINACH]
    farm = flat[flat["plot_id"] == "Farm-level"]
    assert farm["crop_code"].tolist() == [2]
    assert flat["crop_code"].notna().all()


def _frame(codes, unit="Esir Medium"):
    """A crop_production-shaped frame: one farm, one package, one row per code."""
    idx = pd.MultiIndex.from_tuples(
        [("2015-16", "HH", "H_1_1", "Leafy Greens", unit, f"reported:crop_code:{c}")
         for c in codes], names=["t", "i", "plot_id", "j", "u", "production_obs"])
    return pd.DataFrame({"Quantity": [2.0] * len(codes),
                         "crop_code": pd.array(codes, dtype="Int64")}, index=idx)


def _table(by_code=True):
    rows = [("2015-16", "Leafy Greens", KALE, "Esir Medium", 1.5),
            ("2015-16", "Leafy Greens", SPINACH, "Esir Medium", 0.8)]
    df = pd.DataFrame(rows, columns=["t", "j", "crop_code", "u", "KgFactor"])
    df["Source"] = "WB Crop_CF Wave 3"
    if not by_code:
        df = df.drop(columns="crop_code")
    keys = ["t", "j", "crop_code", "u"] if by_code else ["t", "j", "u"]
    return df.set_index(keys)


def test_kale_and_spinach_on_one_farm_keep_their_own_factor():
    f = harvest_kg_factors(_frame([KALE, SPINACH, CABBAGE]), shipped_factors=_table())
    src = f["KgFactorSource"].astype(str).tolist()
    kg = f["kg_per_unit"].to_numpy(dtype=float, na_value=np.nan)
    assert src[:2] == ["shipped", "shipped"]
    assert kg[0] == pytest.approx(1.5) and kg[1] == pytest.approx(0.8)
    # Cabbage has no Esir factor and borrows none through the shared label.
    assert src[2] != "shipped"


def test_a_label_keyed_table_with_both_crops_is_refused():
    """The (t, j, u) table holding both factors is ambiguous: refused, never averaged."""
    with pytest.raises(ValueError, match="ambiguous"):
        harvest_kg_factors(_frame([KALE, SPINACH]), shipped_factors=_table(by_code=False))


def test_a_frame_without_the_column_cannot_use_the_code_table():
    """Without the key the table is ambiguous on (t, j, u): refused, and the
    message names the key the frame lacks."""
    frame = _frame([KALE, SPINACH]).drop(columns="crop_code")
    with pytest.raises(ValueError, match=r"ambiguous(.|\n)*\['crop_code'\] could not be joined"):
        harvest_kg_factors(frame, shipped_factors=_table())


# ---------------------------------------------------------------------------
# requires_s3: the real loader and the served table
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_the_loader_keeps_both_crops_and_warns_about_nothing(eth):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        cf = eth.crop_conversion_factors()
    assert not [w for w in caught if "DISAGREE on" in str(w.message)]
    assert list(cf.index.names) == ["t", "j", "crop_code", "u"] and cf.index.is_unique
    flat = cf.reset_index()
    esir = flat[(flat["j"] == "Leafy Greens") & flat["u"].str.startswith("Esir")]
    for t in eth.CROP_CF_FILES:
        codes = set(esir.loc[esir["t"] == t, "crop_code"])
        assert {KALE, SPINACH} <= codes, (t, codes)
        assert CABBAGE not in codes
        wide = esir[esir["t"] == t].pivot(index="u", columns="crop_code", values="KgFactor")
        both = wide[[KALE, SPINACH]].dropna()
        assert (both[KALE] != both[SPINACH]).any(), t


@pytest.mark.requires_s3
def test_by_code_false_is_the_label_table_with_the_ten_keys_dropped(eth):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        old = eth.crop_conversion_factors(by_code=False)
    msgs = [str(w.message) for w in caught if "DISAGREE on" in str(w.message)]
    assert msgs and "DROPPED 10 key(s)" in msgs[0]
    assert list(old.index.names) == ["t", "j", "u"] and old.index.is_unique


@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Ethiopia").crop_production()


@pytest.mark.requires_s3
def test_every_served_row_carries_its_code(served):
    code = served["crop_code"]
    assert str(code.dtype) == "Int64" and code.notna().all()
    obs = served.index.get_level_values("production_obs").astype(str)
    stated = pd.to_numeric(obs.str.extract(r"^reported:crop_code:(\d+)$")[0])
    has = stated.notna().to_numpy()
    assert has.sum() > 0
    assert (stated[has].astype("Int64").to_numpy() == code.to_numpy()[has]).all()


@pytest.mark.requires_s3
def test_the_code_table_weighs_the_leafy_greens_it_could_not(eth, served):
    """The issue's 1,813 harvests, by wave, and nothing else gained."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        new = harvest_kg_factors(served, shipped_factors=eth.crop_conversion_factors())
        old = harvest_kg_factors(served, shipped_factors=eth.crop_conversion_factors(by_code=False))
    q = pd.to_numeric(served["Quantity"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    kn = new["kg_per_unit"].to_numpy(dtype=float, na_value=np.nan)
    ko = old["kg_per_unit"].to_numpy(dtype=float, na_value=np.nan)
    gained = (q > 0) & np.isfinite(kn) & ~np.isfinite(ko)
    t = served.index.get_level_values("t").astype(str).to_numpy()
    j = served.index.get_level_values("j").astype(str).to_numpy()
    assert pd.Series(t[gained]).value_counts().sort_index().to_dict() == GAINED
    assert set(j[gained]) == {"Leafy Greens"}
    codes = served["crop_code"].to_numpy()[gained]
    assert set(codes.tolist()) <= {KALE, SPINACH}
    both = (q > 0) & np.isfinite(kn) & np.isfinite(ko)
    assert np.array_equal(kn[both], ko[both])
