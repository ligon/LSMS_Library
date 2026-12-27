"""Mali EACI food totals independently reconstructed from both passages."""
import importlib

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root, data_root


@pytest.mark.requires_s3
def test_eaci_quantity_codes_and_expenditures(tmp_path, monkeypatch):
    # A parallel all-wave build introduces EHCVM-only Quantity_kg into
    # this subset between the two reads. Exercise one isolated cold,
    # repeat and assumed-fresh sequence, including the complete schema.
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    data_root.cache_clear()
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
        new = float(np.float32(999.9))
        assert raw.eq(new).sum().tolist() == ([11, 2, 0] if passage == 1 else [3, 0, 0])
        assert not get_dataframe(path)[fields].eq(new).any().any()

    mali = ll.Country("Mali")
    lines = mali[wave].food_acquired()
    # The read removes only the coded cells. Dropped streams and a sum
    # to zero would both fail these independent checks.
    assert len(lines) == 156_676
    key = "Mali::food_acquired::coded-acquisition"
    empty = lines[["Quantity", "Expenditure"]].isna().all(axis=1)
    assert empty.sum() == 159
    # Normalize the pandas and Arrow boolean representations before comparing.
    recorded = lines.Derivation.eq(key).fillna(False).astype("boolean")
    assert recorded.equals(empty.astype("boolean"))
    assert lines.loc[empty].groupby(level="s", observed=True).size().to_dict() == {
        "purchased": 31, "produced": 97, "inkind": 31,
    }
    inputs = mali.derivation_inputs(key)
    assert len(inputs) == 159 and inputs.index.is_unique
    assert inputs.index.get_level_values("s").value_counts().to_dict() == {
        "purchased": 31, "produced": 97, "inkind": 31,
    }
    assert inputs.xs("produced", level="s").s13q04a.eq(float(np.float32(999.9))).sum() == 2
    assert inputs.xs("purchased", level="s").s13q03c.eq(99_999_999).sum() == 31
    assert not lines.Quantity.isin([*codes, 999.9, float(np.float32(999.9))]).any()
    money = lines.xs("Value", level="u")
    assert money.Quantity.isna().all()
    assert money.Expenditure.gt(0).sum() == 1_035
    # GH #2020 ruling (2026-12-18): the 21 zero-amount purchases with a coded
    # quantity are kept. The 999.9 decision (GH #2482) adds one more.
    assert money.Expenditure.eq(0).sum() == 22
    assert money.Expenditure.sum() == 1_056_550
    acquired = mali.food_acquired(waves=[wave])
    assert len(acquired) == 122_323
    marked = acquired[acquired.Derivation.eq(key).fillna(False)]
    assert len(marked) == acquired.attrs["derivations"]["Mali"][key]["rows"] == 150
    # The 159 original answers cover the 150 marked keys without
    # exposing a household ID in this test.
    reported = inputs.index.droplevel(["visit", "item"]).unique()
    served = marked.index.droplevel("v").reorder_levels(reported.names)
    assert len(reported) == 150 and reported.isin(served).all()
    mapping = importlib.import_module("lsms_library.countries.Mali.2014-15._.mapping")
    assert set(mali.derivations()[key].raw_variables) <= set(inputs.columns)
    for passage, part in inputs.groupby(level="visit", observed=True):
        mask = mapping.derive_coded_acquisitions(part, int(passage))
        for stream, yes in mask.items():
            assert yes[part.index.get_level_values("s") == stream].all()
    assert marked[["Quantity", "Expenditure"]].isna().all(axis=1).sum() == 142
    # Eight pooled keys also contain measured contributions.
    assert marked.Quantity.sum() == 39 and marked.Expenditure.sum() == 2_250
    assert marked.index.get_level_values("u").tolist().count("Unknown") == 17
    assert acquired.attrs["missing_codes"]["Mali"]["cells"] == 1_254
    for trust in (False, True):
        cached = ll.Country("Mali", assume_cache_fresh=trust).food_acquired(waves=[wave])
        pd.testing.assert_frame_equal(acquired, cached, check_exact=True)
        assert cached.attrs["missing_codes"] == acquired.attrs["missing_codes"]
    assert acquired.xs("Value", level="u").Quantity.isna().all()
    assert acquired.Expenditure.sum() == 152_532_260
    purchases = mali.food_expenditures(waves=[wave])
    feature = ll.Feature("food_expenditures")
    paid = feature(["Mali"], waves=[wave])
    total = feature(["Mali"], waves=[wave], basis="total", valuation="median_price")
    assert len(purchases) == len(paid) == 90_885
    assert purchases.Expenditure.sum() == paid.Expenditure.sum() == 152_532_260
    # Q-2084 and Q-2084r previously left XOF 223,627,807.30 on 108,506
    # rows. Removing the 999.9 codes (#2482) leaves 108,505 rows at
    # XOF 223,528,523.97. Refusing the median for 2,084 Autre reports
    # (#2457) removes another 1,747 keys and reduces 337 bills.
    assert len(total) == 106_758
    assert total.Expenditure.sum() == pytest.approx(215_290_607.0789216, abs=.01)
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
    # #2482 adds one more coded quantity beside a recorded zero. Identify
    # it from its raw response, then verify the original 21 unchanged.
    from lsms_library.countries.Mali._.mali import eaci14_i
    from lsms_library.local_tools import all_dfs_from_orgfile
    root = countries_root() / "Mali"
    names = all_dfs_from_orgfile(root / "_" / "categorical_mapping.org",
                                 to_numeric=False, encoding="utf-8")["harmonize_food"]
    preferred = names.set_index("Code")["Preferred Label"]
    extra = []
    for passage in (1, 2):
        raw = get_dataframe(root / "2014-15" / "Data" / f"EACIALI_p{passage}.dta",
                            missing_codes=False,
                            columns=["grappe", "menage", "s13q01", "s13q03a", "s13q03c"])
        new = raw.s13q03a.eq(float(np.float32(999.9))) & raw.s13q03c.eq(0)
        for _, row in raw.loc[new].iterrows():
            extra.append((eaci14_i(row[["grappe", "menage"]]), preferred.loc[row.s13q01.strip()]))
    assert len(pairs) == 22 and len(extra) == 1 and extra[0] in pairs
    pairs.remove(extra[0])
    assert len(pairs) == 21
    assert dict(collections.Counter(j for _, j in pairs)) == ZERO_BILL_ITEMS
    assert len({i for i, _ in pairs}) == ZERO_BILL_HOUSEHOLDS
    digest = hashlib.sha256("\n".join(f"{i}\t{j}" for i, j in pairs).encode("utf-8"))
    assert digest.hexdigest() == ZERO_BILL_KEYS_SHA256
