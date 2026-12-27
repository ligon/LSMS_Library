"""Conversion covers all local-currency totals and parts exactly once."""
import pandas as pd
import pytest

from lsms_library.conversion import _load_factors, convert
from lsms_library.currency import _monetary_columns


TOTALS = ["Cash", "InKind", "Food", "NonFood", "Combined"]
PARTS = ["AmountRural", "AmountUrban", "AmountAbroad"]


@pytest.mark.parametrize("country", [None, "Uganda", "Burkina_Faso", "Mali", "Niger",
                                     "Ethiopia", "Tanzania", "Nigeria", "Malawi"])
def test_transfer_currency_registry(country):
    assert _monetary_columns("private_transfers", country) == set(TOTALS + PARTS)


@pytest.mark.parametrize("basis", ["FX", "PPP-2017"])
def test_transfer_amounts_convert_once_without_filling_unknowns(basis):
    fields = TOTALS + PARTS
    data = pd.DataFrame({k: [100.0 * i, None, 0.0] for i, k in enumerate(fields, 1)})
    data["OriginCode"] = [2, 1, 0]
    data["ForeignAmount"] = [11, 22, 33]
    data.index = pd.MultiIndex.from_product(
        [["2015-16"], ["a", "b", "c"], ["ETB"]], names=["t", "i", "currency"])
    original = data.copy()
    converted = convert(data, basis, country="Ethiopia", interview_dates={})
    rates = _load_factors()
    rate = rates.loc[(rates.Country == "Ethiopia") & (rates._date <= "2015-01-01"), basis].iloc[-1]
    assert rate > 0 and rate != 1
    assert converted.index.get_level_values("currency").unique().tolist() == [basis]
    for field in fields:
        assert converted[field].iloc[0] == pytest.approx(data[field].iloc[0] / rate)
        assert pd.isna(converted[field].iloc[1])
        assert converted[field].iloc[2] == 0
    for field in ("OriginCode", "ForeignAmount"):
        assert converted[field].tolist() == data[field].tolist()
    pd.testing.assert_frame_equal(data, original)
