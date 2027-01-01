"""#2793. Numeric GLSS6 Section 8H food codes survive label drift."""
from pathlib import Path
import runpy
import sys
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from lsms_library import _ghanalss_8h_screener_audit as audit
from lsms_library import local_tools
from lsms_library.paths import countries_root

WAVE = "2012-13"


@pytest.fixture
def produce(monkeypatch):
    """Run the wave up to its country crosswalk with invented answers."""
    here = countries_root() / "GhanaLSS" / WAVE / "_"
    # The third affirmative line is a price-only repeat of the first.
    # Excluded answers deliberately have missing or unknown item codes.
    raw = pd.DataFrame({
        "hid": ["test-home"] * 5,
        "foodcd": [701., 702., 701., np.nan, 703.],
        "s8hq1": [71., 71., 71., np.nan, 72.],
        "s8hq9": [0., 42., 0., 42., 42.],
        "s8hq10": [11., np.nan, 15., 99., 99.],
        **{f"s8hq{n}": [n + 10., 5. if n == 8 else 0., np.nan, 25., 25.]
           for n in range(3, 9)},
    })
    categories = {
        "foodcd": {701: "new spelling", 702: "stable"},
        "s8hq1": {71: "yes", 72: "no"},
        "s8hq9": {0: "piece", 42: "bundle"},
    }
    foods = pd.DataFrame({
        "Code_8h": [701., 702., np.nan],
        "Label_8h": ["old spelling", "stable", None],
        "Preferred Label": ["Test fruit", "Test grain", "Purchase only"],
    })
    units = pd.DataFrame({"u": ["piece", "bundle"], "Preferred Label": ["Each", "Pack"]})

    def read(path, *, convert_categoricals=True, categories_only=False):
        assert Path(path).name == "sec8h.dta"
        if categories_only:
            return categories
        if convert_categoricals:
            return raw.replace(categories)
        return raw.copy()

    def food_map(*, idxvars, **kwargs):
        if idxvars["Code"] == "Label_8h":
            return foods.set_index("Label_8h")["Preferred Label"].to_dict()
        return {}

    def purchases(path, *args, **kwargs):
        assert Path(path).name == "sec9b.dta"
        return pd.DataFrame(
            {f"Expenditure_{n}": [8.] for n in range(1, 7)},
            index=pd.MultiIndex.from_tuples([("test-home", "Purchase only")], names=["i", "j"]),
        )

    monkeypatch.chdir(here)
    monkeypatch.setattr(sys, "path", [str(here.parents[1] / "_"), *sys.path])
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "df_data_grabber", purchases)
    monkeypatch.setattr(local_tools, "get_categorical_mapping", food_map)
    tables = {"harmonize_food": foods, "unit_label": units}
    monkeypatch.setattr(local_tools, "df_from_orgfile", lambda path, name: tables[name].copy())

    def run():
        with patch.dict(sys.modules):
            sys.modules.pop("ghanalss", None)
            return runpy.run_path(str(here / "food_acquired.py"))["fa"]

    return raw, foods, run


def test_code_lookup_preserves_units_screening_and_visit_prices(produce):
    _, _, run = produce
    food = run()
    assert food.index.is_unique
    assert food.xs("purchased", level="s").Expenditure.sum() == 48.
    own = food.xs("produced", level="s").reset_index()
    assert len(own) == 7
    fruit = own[own.j == "Test fruit"].sort_values("visit")
    assert fruit.visit.tolist() == list(range(2, 8))
    assert fruit.Quantity.tolist() == list(range(13, 19))
    assert fruit.u.eq("Each").all()
    assert fruit.Price.eq(13.).all()
    assert fruit.Expenditure.tolist() == (fruit.Quantity * 13.).tolist()
    assert fruit.Derivation.tolist() == [audit.DERIVATION_8H] * 6
    grain = own[own.j == "Test grain"]
    assert grain[["u", "visit", "Quantity"]].values.tolist() == [["Pack", 7, 5.]]
    assert grain[["Expenditure", "Price", "Derivation"]].isna().all(axis=None)


@pytest.mark.parametrize("code", [np.nan, 701.5, 799.])
def test_missing_or_unknown_affirmative_code_stops_the_build(produce, code):
    raw, _, run = produce
    raw.loc[0, "foodcd"] = code
    with pytest.raises(ValueError, match="2012-13 Code_8h: .* with no label in harmonize_food"):
        run()


@pytest.mark.parametrize("field, bad", [
    ("Code_8h", 701.), ("Code_8h", 702.5), ("Preferred Label", " "),
])
def test_invalid_item_dictionary_stops_the_build(produce, field, bad):
    _, foods, run = produce
    foods.loc[1, field] = bad
    with pytest.raises(ValueError, match="unique integer Code_8h"):
        run()


@pytest.mark.requires_s3
def test_held_source_codes_cover_every_nonblank_item_and_retain_old_matches():
    here = countries_root() / "GhanaLSS" / WAVE
    path = here / "Data" / "PARTB" / "sec8h.dta"
    raw = local_tools.get_dataframe(path, convert_categoricals=False)
    labelled = local_tools.get_dataframe(path, convert_categoricals=True)
    categories = local_tools.get_dataframe(path, categories_only=True)
    keys = ["hid", "clust", "nh", *(f"s8hq{i}" for i in range(2, 9)), "s8hq10"]
    pd.testing.assert_frame_equal(raw[keys], labelled[keys])
    for col in ("s8hq1", "s8hq9", "foodcd"):
        decoded = raw[col].map(categories[col]).astype("string")
        pd.testing.assert_series_equal(decoded, labelled[col].astype("string"))

    maps = audit._load_wave_maps(WAVE)
    code_map = maps["food_8h"]
    assert len(code_map) == 63
    assert set(raw.foodcd.dropna()) == set(code_map) == set(categories["foodcd"])
    legacy = local_tools.get_categorical_mapping(
        tablename="harmonize_food", idxvars={"Code": "Label_8h"},
        dirs=[str(here / "_")], Label="Preferred Label",
    )
    old = labelled.foodcd.map(legacy).astype("string")
    new = raw.foodcd.map(code_map).astype("string")
    matched = old.str.strip().fillna("").ne("")
    pd.testing.assert_series_equal(old[matched], new[matched])

    # What the text lookup lost: affirmative lines with a positive quantity.
    quantities = raw[[f"s8hq{i}" for i in range(3, 9)]].apply(pd.to_numeric, errors="coerce")
    lost = labelled.s8hq1.eq("yes") & ~matched & quantities.gt(0).any(axis=1)
    assert int(lost.sum()) == 308
    assert raw.loc[lost, "hid"].nunique() == 290
    assert int(quantities[lost].gt(0).sum().sum()) == 1_200

    classified = audit.classify_8h_screener_rows(raw, WAVE, df_cat=labelled, maps=maps)
    assert classified.item_mapped.eq(raw.foodcd.notna()).all()
    assert classified.kept_by_eq_yes.eq(labelled.s8hq1.eq("yes")).all()
