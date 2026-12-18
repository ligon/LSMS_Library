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
    # GH #2020 ruling (2026-12-18): the 21 zero-amount purchases with a coded
    # quantity are kept although the code is decoded at the read (GH #1983).
    assert money.Expenditure.eq(0).sum() == 21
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


#: GH #2020 ruling (@ligon, 2026-12-18): a purchase whose quantity is a missing
#: code, paid 0, on a recorded unit still says the item was consumed.  These
#: are the 21 such 2014-15 lines, as served before the GH #1983 decode.
ZERO_BILL_CODED_QUANTITY = sorted([
    ("EACI14_15006", "Arachide"), ("EACI14_173003", "Mil"), ("EACI14_173006", "Mil"),
    ("EACI14_357009", "Gombo"), ("EACI14_357009", "Oignon"),
    ("EACI14_44006", "Feuilles de baobab"),
    ("EACI14_492009", "Autres produits alimentaires"), ("EACI14_492009", "Bonbon"),
    ("EACI14_492009", "Noix de cola"), ("EACI14_541006", "Citron"),
    ("EACI14_624009", "Beurre de karité"), ("EACI14_636009", "Pâte d'arachide"),
    ("EACI14_703006", "Piment"), ("EACI14_703006", "Sel"),
    ("EACI14_728006", "Mil"), ("EACI14_728006", "Riz"),
    ("EACI14_729009", "Lait caillé"), ("EACI14_729009", "Lait frais"),
    ("EACI14_745009", "Feuilles de baobab"), ("EACI14_849009", "Farine de blé"),
    ("EACI14_988001", "Concentré de tomate"),
])


@pytest.mark.requires_s3
def test_the_21_zero_bill_coded_purchases_are_kept():
    acquired = ll.Country("Mali").food_acquired(waves=["2014-15"])
    zero = acquired.xs("Value", level="u")
    zero = zero[zero.Expenditure.eq(0)]
    assert set(zero.index.get_level_values("s")) == {"purchased"}
    assert zero.Quantity.isna().all()
    pairs = sorted(zip(zero.index.get_level_values("i"), zero.index.get_level_values("j")))
    assert pairs == ZERO_BILL_CODED_QUANTITY
