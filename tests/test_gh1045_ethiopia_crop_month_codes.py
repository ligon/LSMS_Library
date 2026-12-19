"""A bad optional month must not drop a crop-production build (GH #1045)."""
import importlib.util
import sys

import pandas as pd
import pytest

from lsms_library.paths import countries_root


@pytest.fixture(scope="module")
def eth():
    path = countries_root() / "Ethiopia" / "_" / "ethiopia.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("ethiopia_crop_month_test", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def test_whole_calendar_codes_keep_the_declared_relabel(eth):
    raw = pd.Series([*range(1, 14), "2.0", 0, 14, "", None],
                    index=range(20, 38), name="Local month")
    expected = pd.Series([9, 10, 11, 12, 1, 2, 3, 4, 5, 6, 7, 8, 9,
                          10, pd.NA, pd.NA, pd.NA, pd.NA],
                         index=raw.index, name=raw.name, dtype="Int64")
    pd.testing.assert_series_equal(eth._greg_month(raw), expected)


@pytest.mark.parametrize("bad", [2.5, "2.5", float("inf"), float("-inf")])
@pytest.mark.parametrize("side", ["planting", "harvest"])
def test_invalid_optional_month_is_equivalent_to_blank_in_producer(eth, bad, side):
    keys = {"hh": ["HH1", "HH2"], "holder": ["H1", "H2"], "parcel": [1, 1],
            "field": [1, 1], "code": [7, 7]}
    colmap = {"hhid": "hh", "holder_id": "holder", "parcel_id": "parcel",
              "field_id": "field", "crop_code": "code", "quantity": "qty",
              "harvest_month": "hm", "pl_crop_code": "code", "pl_month": "pm"}

    def build(value):
        harvest = pd.DataFrame({**keys, "qty": [7.25, 1.0],
                                "hm": [value if side == "harvest" else 1, 13]})
        planting = pd.DataFrame({**keys, "pm": [value if side == "planting" else 13, 2]})
        return eth.crop_production_for_wave("2011-12", harvest, planting, None, colmap)

    expected = build(None)
    actual = build(bad)
    pd.testing.assert_frame_equal(actual, expected)
    assert len(actual) == 2
    assert str(actual["harvest_month"].dtype) == str(actual["planting_month"].dtype) == "Int64"
    assert actual["Quantity"].sum() == 8.25
    assert actual[side + "_month"].isna().sum() == 1
