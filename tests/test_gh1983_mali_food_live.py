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
    # Ruling Q-2084r (2026-12-21, "Blank and count, like R11"): median_price
    # leaves unvalued a produced or gifted row whose own quantity Site Q
    # flags.  In Mali 2014-15 that is 24 rows it priced (all flagged high),
    # XOF 29,628,444.29; the frame has 22 fewer rows (was 108,528).
    assert len(total) == 108_506
    # Ruling Q-2084, the full donor rule (2026-12-20): median_price no longer
    # takes a purchase Site Q flags as a donor; 43 of Mali 2014-15's valued
    # rows reprice, XOF +961.43 (was 253,255,290.16).  Then Q-2084r, above
    # (was 253,256,251.59).
    assert total.Expenditure.sum() == pytest.approx(223_627_807.30135921, abs=.01)
    assert total.xs("purchased", level="s").Expenditure.sum() == paid.Expenditure.sum()


#: GH #2020 ruling (@ligon, 2026-12-18): a purchase whose quantity is a missing
#: code, paid 0, on a recorded unit still says the item was consumed.  The 21
#: such 2014-15 lines, as served before the GH #1983 decode, pinned without
#: their household identifiers (issue #1983): the items, the number of
#: households, and one SHA-256 of the sorted ``i<TAB>j`` lines.
ZERO_BILL_ITEMS = {
    "Arachide": 1, "Autres produits alimentaires": 1, "Beurre de karité": 1,
    "Bonbon": 1, "Citron": 1, "Concentré de tomate": 1, "Farine de blé": 1,
    "Feuilles de baobab": 2, "Gombo": 1, "Lait caillé": 1, "Lait frais": 1,
    "Mil": 3, "Noix de cola": 1, "Oignon": 1, "Piment": 1, "Pâte d'arachide": 1,
    "Riz": 1, "Sel": 1,
}
ZERO_BILL_HOUSEHOLDS = 15
ZERO_BILL_KEYS_SHA256 = "74d3a7759717ed242a97f68b47db4ef460cc85976f666744b71fc87e6495ad3e"


@pytest.mark.requires_s3
def test_the_21_zero_bill_coded_purchases_are_kept():
    import collections
    import hashlib
    acquired = ll.Country("Mali").food_acquired(waves=["2014-15"])
    zero = acquired.xs("Value", level="u")
    zero = zero[zero.Expenditure.eq(0)]
    assert set(zero.index.get_level_values("s")) == {"purchased"}
    assert zero.Quantity.isna().all()
    pairs = sorted(zip(zero.index.get_level_values("i"), zero.index.get_level_values("j")))
    assert len(pairs) == 21
    assert dict(collections.Counter(j for _, j in pairs)) == ZERO_BILL_ITEMS
    assert len({i for i, _ in pairs}) == ZERO_BILL_HOUSEHOLDS
    digest = hashlib.sha256("\n".join(f"{i}\t{j}" for i, j in pairs).encode("utf-8"))
    assert digest.hexdigest() == ZERO_BILL_KEYS_SHA256
