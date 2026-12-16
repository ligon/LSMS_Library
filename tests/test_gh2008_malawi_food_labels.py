"""Use Malawi's generic food label in IHS6 and IHPS 2024 (#2008)."""
import contextlib
import importlib.util
import json
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import Country, LabelPassThroughError, LabelPassThroughWarning
from lsms_library.paths import countries_root


@pytest.fixture
def malawi(monkeypatch):
    path = countries_root() / "Malawi" / "_" / "malawi.py"
    spec = importlib.util.spec_from_file_location("malawi_2008", path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setattr(sys, "path", list(sys.path))
    spec.loader.exec_module(module)
    return module


def decode(module, wave, labels):
    idx = pd.MultiIndex.from_arrays(
        [[wave] * len(labels), ["house"] * len(labels), labels, ["kg"] * len(labels),
         ["purchased"] * len(labels)], names=["t", "i", "j", "u", "s"])
    frame = pd.DataFrame({"Expenditure": range(1, len(labels) + 1)}, index=idx)
    with contextlib.chdir(countries_root() / "Malawi" / wave / "_"):
        return module.apply_harmonize_food(frame, wave, level="j")


def test_generic_other_uses_both_historical_spellings_and_keeps_named_foods(malawi):
    for wave in ("2010-11", "2013-14", "2016-17", "2019-20", "2024-25"):
        labels = ["Other (specify)"]
        if wave == "2016-17":
            labels.append("Other(specify)")
        out = decode(malawi, wave, labels)
        assert out.index.get_level_values("j").tolist() == ["Other"] * len(labels)
    early = decode(malawi, "2004-05", ["Other cereals", "Other beverages"])
    assert early.index.get_level_values("j").tolist() == ["Other Cereals", "Other Beverages"]


@pytest.mark.parametrize("strict", ["0", "1"])
def test_generic_other_through_country_and_feature(malawi, monkeypatch, strict):
    folder = countries_root() / "Malawi" / "2024-25" / "_"
    items = json.loads((folder / "borrow_dictionaries.json").read_text())["current_items"]
    generic = [label for label in items.values() if label == "Other (specify)"]
    assert len(generic) == 10
    frame = decode(malawi, "2024-25", generic + [items["509"]])
    frame.attrs["id_converted"] = True

    def synthetic(self, waves, method, **kwargs):
        assert self.name == "Malawi" and method == "food_acquired"
        return frame.copy()

    monkeypatch.setenv("LSMS_LABELS_STRICT", strict)
    monkeypatch.setattr(Country, "_aggregate_wave_data", synthetic)
    monkeypatch.setattr(Country, "_join_v_from_sample",
                        lambda self, df: df.assign(v="cluster").set_index("v", append=True))
    country = ll.Country("Malawi", preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error", LabelPassThroughWarning)
        a = country.food_expenditures(labels="Aggregate")
        b = ll.Feature("food_expenditures")(["Malawi"], labels="Aggregate")
    for served in (a, b):
        assert "labels_unmatched" not in served.attrs
        assert served.groupby(level="j").Expenditure.sum().to_dict() == {
            "Other": 55, "Poultry": 11,
        }

    # Genuine holes in this vocabulary must still be visible.
    missing = frame.rename(index={"Other": "Unmapped test food"}, level="j")
    if strict == "1":
        with pytest.raises(LabelPassThroughError):
            country._relabel_j(missing, "Aggregate", reaggregate=False)
    else:
        with pytest.warns(LabelPassThroughWarning):
            result = country._relabel_j(missing, "Aggregate", reaggregate=False)
        assert result.attrs["labels_unmatched"]["examples"] == ["Unmapped test food"]
