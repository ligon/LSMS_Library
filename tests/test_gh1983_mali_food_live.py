"""Mali EACI food totals independently reconstructed from both passages."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


@pytest.mark.requires_s3
def test_eaci_quantity_codes_and_expenditures():
    wave = "2014-15"
    codes = [9999., 9999.9, float(np.float32(9999.9))]
    for passage, counts in [(1, [855, 58, 12]), (2, [202, 37, 19])]:
        path = countries_root() / "Mali" / wave / "Data" / f"EACIALI_p{passage}.dta"
        fields = ["s13q03a", "s13q04a", "s13q05a"]
        raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)[fields]
        labelled = get_dataframe(path, missing_codes=False)[fields]
        # GH #1983: the default read decodes them (Mali/_/missing_codes.yml).
        assert not get_dataframe(path)[fields].isin(codes).any().any()
        pd.testing.assert_frame_equal(labelled, raw, check_dtype=False)
        assert raw.isin(codes).sum().tolist() == counts

    mali = ll.Country("Mali")
    lines = mali[wave].food_acquired()
    assert not lines.Quantity.isin(codes).any()
    money = lines.xs("Value", level="u")
    assert money.Quantity.isna().all()
    assert money.Expenditure.gt(0).sum() == 1022
    # GH #1983: a coded quantity is missing at the read, so a zero bill no
    # longer makes its row eligible; the 21 zero-amount coded purchases go.
    assert money.Expenditure.eq(0).sum() == 0
    assert money.Expenditure.sum() == 1_045_575
    acquired = mali.food_acquired(waves=[wave])
    assert acquired.xs("Value", level="u").Quantity.isna().all()
    assert acquired.Expenditure.sum() == 152_532_260
    purchases = mali.food_expenditures(waves=[wave])
    feature = ll.Feature("food_expenditures")
    paid = feature(["Mali"], waves=[wave])
    total = feature(["Mali"], waves=[wave], basis="total", valuation="median_price")
    assert len(purchases) == len(paid) == 90_885
    assert purchases.Expenditure.sum() == paid.Expenditure.sum() == 152_532_260
    assert len(total) == 108_528
    assert total.Expenditure.sum() == pytest.approx(253_255_290.16240436, abs=.01)
    assert total.xs("purchased", level="s").Expenditure.sum() == paid.Expenditure.sum()
