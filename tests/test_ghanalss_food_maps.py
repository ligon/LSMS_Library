"""GLSS1/2 module-specific FOODCD lists and GhanaLSS group selection (#1082, #956)."""
import runpy
import sys
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.countries.GhanaLSS._.ghanalss import (
    reconcile_after_crosswalk, to_country_food_labels,
)
from lsms_library.country import LabelAmbiguousError, Wave
from lsms_library.paths import countries_root


EARLY = ("1987-88", "1988-89")


@pytest.mark.parametrize("year", EARLY)
@pytest.mark.filterwarnings("error:More than one table")
def test_section_12_lists_agree_across_readers(year):
    here = countries_root() / "GhanaLSS" / year / "_"
    path = here / "categorical_mapping.org"
    wave = Wave(year, year, Country("GhanaLSS")).categorical_mapping
    assert "foodcd" not in {key.casefold() for key in wave}
    food = wave["harmonize_food"]
    for module in ("12A", "12B"):
        name = f"FOODCD_{module}"
        table = local_tools.df_from_orgfile(path, name=name)
        pd.testing.assert_frame_equal(table, wave[name])
        codes = table.set_index("Code")["Label"]
        assert codes.index.is_unique
        assert codes.notna().all() and codes.str.strip().ne("").all()
        # Repeated Preferred Labels are legitimate. Each *code* has one row.
        active = food[f"Code_{module}"].dropna()
        assert active.is_unique and set(active) == set(codes.index)
        lookup = local_tools.code_label_map(name, [str(here)])
        assert lookup == {key: label for code, label in codes.items()
                          for key in (code, str(code))}
        assert local_tools.get_categorical_mapping(
            tablename=name, dirs=[str(here)], Label="Label"
        ) == {str(code): label for code, label in codes.items()}

    a = wave["FOODCD_12A"].set_index("Code")["Label"]
    b = wave["FOODCD_12B"].set_index("Code")["Label"]
    assert set(a.index) == set(range(301, 362))
    assert set(b.index) == set(a.index) - {331, 340, 343, 345, 356, 357, 358, 359, 361}
    assert a[360] != b[360] == a[361]


@pytest.mark.parametrize("year", EARLY)
def test_same_code_in_both_modules_keeps_its_own_item_and_value(monkeypatch, year):
    """360 is an away meal in 12A. In 12B it names the food at 361 in 12A."""
    here = countries_root() / "GhanaLSS" / year / "_"
    raw = {
        "Y12A.DAT": pd.DataFrame(dict(HID=["test"] * 3, FOODCD=[359., 360., 361.],
                                      CFOODBLV=[2., 3., 7.])),
        "Y12B.DAT": pd.DataFrame(dict(HID=["test"], FOODCD=[360.], VFOODCPD=[5.],
                                      MFOODCLY=[12.], TFOODC=[1.], UTFOODC=[3.])),
    }
    written = {}
    monkeypatch.chdir(here)
    monkeypatch.setattr(sys, "path", [str(here), str(here.parents[1] / "_"), *sys.path])
    monkeypatch.setattr(local_tools, "get_dataframe", lambda f: raw[Path(f).name].copy())
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, f: written.update({f: df}))
    with patch.dict(sys.modules):
        # Each standalone script imports these two modules by their short names.
        for module in ("ghanalss", "mapping"):
            sys.modules.pop(module, None)
        runpy.run_path(str(here / "food_acquired.py"), run_name="__main__")

    frame = written["food_acquired.parquet"]
    assert frame.index.names == ["t", "i", "j", "u", "s", "visit"]
    assert frame.index.is_unique
    assert frame["Quantity"].equals(frame["Expenditure"])
    assert frame["Expenditure"].to_dict() == {
        (year, "test", "Other Prepared Meals", "Value", "purchased", 1): 5.,
        (year, "test", "Other Miscellaneous Food Items", "Value", "purchased", 1): 7.,
        (year, "test", "Other Miscellaneous Food Items", "Value", "produced", 1): 70.,
    }


@pytest.mark.parametrize("year", ["1991-92", "1998-99"])
def test_sorghum_aliases_and_the_millet_group_are_two_different_steps(year):
    country = Country("GhanaLSS")
    food = Wave(year, year, country).categorical_mapping["harmonize_food"]
    labels = food.dropna(subset=["Code_8h"]).set_index("Code_8h")["Preferred Label"]
    native = pd.DataFrame({
        "j": labels.loc[[4, 7, 5, 6]].to_list(),
        "Quantity": [2., 3., 7., 11.],
        "Price": 1.,
        "Expenditure": float("nan"),
    }).assign(t=year, i="test", u="Kg", s="produced", visit=2)
    native = native.set_index(["t", "i", "j", "u", "s", "visit"])
    assert native.index.is_unique
    mapped = to_country_food_labels(native, year)
    assert mapped.index.duplicated().sum() == 1
    fine = reconcile_after_crosswalk(mapped)
    assert fine.index.is_unique and fine.Expenditure.isna().all()
    assert fine.reset_index().set_index("j").Quantity.to_dict() == {
        "Guinea Corn/Sorghum": 5., "Millet": 7., "Millet (flour)": 11.,
    }
    # The two production names and the purchase name cannot be recovered
    # from a country label. The published Aggregate target is unambiguous.
    with pytest.raises(LabelAmbiguousError):
        country._relabel_j(fine, year, reaggregate=False)
    amount = country._relabel_j(fine[["Quantity"]], "Aggregate", reaggregate=True)
    assert amount.reset_index().set_index("j").Quantity.to_dict() == {
        "Millet/Sorghum": 12., "Millet (flour)": 11.,
    }


@pytest.mark.filterwarnings("error::lsms_library.country.LabelPassThroughWarning")
def test_aggregate_uses_the_country_partition_before_and_after_summing(monkeypatch):
    # GLSS7's historical groups pool the rices and give each milk two
    # targets. The published country groups preserve these distinctions.
    foods = ["Rice (local)", "Rice (imported)", "Milk (fresh)", "Milk (evaporated)",
             "Macaroni", "Spaghetti"]
    food = pd.DataFrame({"j": foods, "Expenditure": [1., 2., 3., 4., 5., 6.]})
    food = food.assign(t="2016-17", v="cluster", i="test", u="Kg", s="purchased",
                       visit=2, Quantity=1., Price=2.).set_index(
                           ["t", "v", "i", "j", "u", "s", "visit"])
    country = Country("GhanaLSS")

    def load(waves, table, **kwargs):
        if table == "sample":
            return pd.DataFrame({"v": ["cluster"], "i": ["test"],
                                 "t": ["2016-17"]}).set_index(["t", "i"])
        assert table == "food_acquired"
        return food.copy()

    monkeypatch.setattr(country, "_aggregate_wave_data", load)
    pd.testing.assert_frame_equal(country.food_acquired(), food)
    pasta = "Macaroni/Spaghetti"
    expected = food.rename(index={"Macaroni": pasta, "Spaghetti": pasta}, level="j")
    actual = country.food_acquired(labels="Aggregate")
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert "labels_unmatched" not in actual.attrs
    for frame, column, total in [
        (country.food_expenditures(labels="Aggregate"), "Expenditure", 11.),
        (country.food_quantities(labels="Aggregate", units="units"), "Quantity", 2.),
    ]:
        assert frame.index.is_unique and "visit" not in frame.index.names
        assert set(frame.index.get_level_values("v")) == {"cluster"}
        assert "labels_unmatched" not in frame.attrs
        assert len(frame) == 5
        amounts = frame.reset_index().set_index("j")[column]
        assert amounts[pasta] == total
        singletons = food.reset_index().set_index("j")[column].loc[foods[:4]]
        assert amounts.drop(pasta).to_dict() == singletons.to_dict()
