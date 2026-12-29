"""GH #1959 (ruling A3, 2026-12-21, "unit facts only"): four registered
constructions of Ethiopia ``crop_production`` harvest and sale cells.

- ``kilos-plus-grams``: W1 section 9 harvest and W1 / W2 section 11 sale are
  KILOS + GRAMS / 1000 where GRAMS is positive, a blank KILOS read as 0 (the
  maintainer's ruling of 2026-12-21: a sub-kilo quantity).
- ``birr-plus-decimal``: W1 section 11 value is BIRR + DECIMAL / 100.
- ``sale-quantity-in-sale-unit``: the one served section 9 row of a
  holder-crop whose sale quantity is in one other unit serves that quantity in
  its own ``Unit_sold``, beside the sale value or its blank (the ruling of
  2026-12-21 on a sale with no value).
- ``sect12-q7-zero-sold``: a section 12 Q7 = 0 beside a positive Q8 is 0 kg.

``TestRules`` needs no data.  The ``requires_s3`` oracles read the source
files and import nothing from ``Ethiopia/_/``.  See Ethiopia/_/CONTENTS.org,
"Unit facts: grams, Birr decimals, sale units, Q7 = 0 (GH #1959)".
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

ETHIOPIA = countries_root() / "Ethiopia"
FARM = "Farm-level"
KPG = "Ethiopia::crop_production::kilos-plus-grams"
BPD = "Ethiopia::crop_production::birr-plus-decimal"
SQU = "Ethiopia::crop_production::sale-quantity-in-sale-unit"
Q7Z = "Ethiopia::crop_production::sect12-q7-zero-sold"
SINGLE = "Ethiopia::crop_production::hh-crop-sale-single-row"
WAVES = ["2011-12", "2013-14", "2015-16", "2018-19", "2021-22"]


@pytest.fixture(scope="module")
def eth():
    sys.path.insert(0, str(ETHIOPIA / "_"))
    spec = importlib.util.spec_from_file_location("ethiopia_1959", ETHIOPIA / "_" / "ethiopia.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _lines(rows, extra=()):
    cols = ["_hh", "_holder", "_code", "_sunit", "Quantity_sold", "Value_sold"] + list(extra)
    df = pd.DataFrame(rows, columns=cols)
    return df.astype({"_hh": "string", "_holder": "string", "_code": "Int64", "_sunit": "string",
                      "Quantity_sold": "float64", "Value_sold": "float64"})


def _nlines(rows):
    return pd.DataFrame(rows, columns=["_holder", "_code", "_nlines"]).astype(
        {"_holder": "string", "_code": "Int64"})


def _keys(value):
    return set() if pd.isna(value) else set(str(value).split("+"))


# ---------------------------------------------------------------------------
# data-free
# ---------------------------------------------------------------------------

class TestRules:

    def test_kilos_plus_grams(self, eth):
        got = eth.derive_kilos_plus_grams(pd.Series([5, 0, np.nan, 3, 2, np.nan, np.nan]),
                                          pd.Series([500, 250, 300, np.nan, 0, np.nan, 0]))
        # A blank KILOS beside positive GRAMS is a sub-kilo quantity (ruling 2026-12-21).
        assert got.iloc[[0, 1, 2, 3, 4]].tolist() == [5.5, 0.25, 0.3, 3.0, 2.0]
        assert got.iloc[[5, 6]].isna().all()        # both blank, or GRAMS 0: stays blank

    def test_birr_plus_decimal_is_hundredths(self, eth):
        got = eth.derive_birr_plus_decimal(pd.Series([10, np.nan, 7, 0]), pd.Series([50, 1, 0, 1]))
        assert got.iloc[[0, 2, 3]].tolist() == [10.5, 7.0, 0.01]
        assert pd.isna(got.iloc[1])                 # the grams ruling does not reach a blank BIRR

    def test_sale_quantity_in_sale_unit(self, eth):
        # No value enters: the row's sale value, recorded or blank, rides beside it.
        got = eth.derive_sale_quantity_in_sale_unit(
            pd.Series([np.nan, 3.0, np.nan, np.nan]),
            pd.Series([4.0, 5.0, np.nan, 4.0]), pd.Series(["Kg", "Kg", "Kg", None]))
        assert got["filled"].tolist() == [True, False, False, False]
        assert got["Quantity_sold"].iloc[0] == 4.0 and got["Quantity_sold"].iloc[1] == 3.0
        assert got["Quantity_sold"].iloc[2:].isna().all()
        assert got["Unit_sold"].iloc[0] == "Kg" and got["Unit_sold"].iloc[1:].isna().all()

    def test_q7_zero_beside_a_value(self, eth):
        got = eth.derive_sect12_q7_zero_sold(pd.Series([0.0, 0.0, np.nan, 5.0]),
                                             pd.Series([100.0, 0.0, 100.0, 10.0]))
        assert got.tolist() == [True, False, False, False]

    def test_a_grams_sale_carries_its_key_with_the_attachment(self, eth):
        got = eth.derive_hh_crop_sale_attachment(
            _lines([("h", "a", 1, "Kg", 2.5, 10.25, True, True)], ["_grams", "_decimal"]),
            _nlines([("a", 1, 1)])).iloc[0]
        assert got.attached and _keys(got.Derivation) == {SINGLE, KPG, BPD}

    def test_a_component_on_a_farm_level_sale_is_keyed_alone(self, eth):
        got = eth.derive_hh_crop_sale_attachment(
            _lines([("h", "a", 1, "Kg", 0.25, 10.0, True, False)], ["_grams", "_decimal"]),
            _nlines([])).iloc[0]
        assert not got.attached and got.Derivation == KPG

    def test_no_component_no_key(self, eth):
        got = eth.derive_hh_crop_sale_attachment(
            _lines([("h", "a", 1, "Kg", 2.0, 10.0, False, False)], ["_grams", "_decimal"]),
            _nlines([("a", 1, 1)])).iloc[0]
        assert got.Derivation == SINGLE

    def test_a_stated_zero_is_served_as_zero_in_its_unit(self, eth):
        got = eth.derive_hh_crop_sale_attachment(
            _lines([("h", "a", 7, "Kg", 0.0, 100.0, True)], ["_zero_stated"]), _nlines([])).iloc[0]
        assert got.Quantity_sold == 0.0 and got.Unit_sold == "Kg" and got.Derivation == Q7Z

    def test_an_unstated_zero_is_not(self, eth):
        got = eth.derive_hh_crop_sale_attachment(
            _lines([("h", "a", 7, "Kg", 0.0, 100.0, False)], ["_zero_stated"]), _nlines([])).iloc[0]
        assert pd.isna(got.Quantity_sold) and pd.isna(got.Unit_sold) and pd.isna(got.Derivation)


# ---------------------------------------------------------------------------
# requires_s3: raw oracles and the served table
# ---------------------------------------------------------------------------

def _raw(wave, fn):
    return get_dataframe(str(ETHIOPIA / wave / "Data" / fn), convert_categoricals=False)


def _num(x):
    return pd.to_numeric(x, errors="coerce").astype("float64")


@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Ethiopia").crop_production().reset_index()


def _keyed(served, key, wave=None):
    g = served if wave is None else served[served.t == wave]
    return g[g.Derivation.astype("string").str.contains(key, regex=False).fillna(False)]


@pytest.mark.requires_s3
def test_w1_section_9_harvest_reads_its_grams(served):
    """Raw oracle: every W1 section 9 line with a crop code and GRAMS positive is
    served at KILOS + GRAMS / 1000 on its field row, a blank KILOS read as 0, and
    carries the key.  (A line with no crop code is served on no crop row; none
    carries the key.)"""
    s9 = _raw("2011-12", "sect9_ph_w1.dta").drop_duplicates()
    k, g = _num(s9["ph_s9q12_a"]), _num(s9["ph_s9q12_b"])
    on = (g > 0) & _num(s9["crop_code"]).notna()
    plot = (s9["holder_id"].map(format_id).astype(str) + "_" + s9["parcel_id"].map(format_id).astype(str)
            + "_" + s9["field_id"].map(format_id).astype(str))
    obs = "reported:crop_code:" + _num(s9["crop_code"]).astype("Int64").astype("string")
    want = pd.Series((k.fillna(0) + g / 1000)[on].values, index=pd.MultiIndex.from_arrays(
        [plot[on].values, obs[on].values]))
    w1 = served[(served.t == "2011-12") & (served.plot_id != FARM)
                & ~served.production_obs.str.startswith("reported:s12:")].set_index(
        ["plot_id", "production_obs"])
    got = w1.loc[want.index, "Quantity"].astype(float)
    np.testing.assert_allclose(got.values, want.values, rtol=0, atol=1e-9)
    keyed = _keyed(w1.reset_index(), KPG)
    pairs = list(zip(keyed.plot_id, keyed.production_obs))
    assert set(want.index) <= set(pairs)
    # The other keyed field rows carry the key with their section 11 sale's grams.
    other = ~pd.Series([p in set(want.index) for p in pairs], index=keyed.index)
    assert keyed.loc[other, "Quantity_sold"].notna().all()


@pytest.mark.requires_s3
def test_grams_beside_a_blank_kilos_are_a_sub_kilo_quantity(served):
    """Ruling 2026-12-21: a positive GRAMS beside a blank KILOS is GRAMS / 1000 kg,
    under the key.  The 15 lines: W1 section 9, 12 lines (3.331 kg), each on its
    field row; W2 section 11, 3 lines (0.054 kg), each on the row serving its
    holder-crop's sale (its one section 9 row, or a Farm-level row)."""
    s9 = _raw("2011-12", "sect9_ph_w1.dta").drop_duplicates()
    k, g = _num(s9["ph_s9q12_a"]), _num(s9["ph_s9q12_b"])
    on = k.isna() & (g > 0)
    assert int(on.sum()) == 12 and round(float(g[on].sum()) / 1000, 3) == 3.331
    assert _num(s9.loc[on, "crop_code"]).notna().all()
    plot = (s9["holder_id"].map(format_id).astype(str) + "_" + s9["parcel_id"].map(format_id).astype(str)
            + "_" + s9["field_id"].map(format_id).astype(str))
    obs = "reported:crop_code:" + _num(s9["crop_code"]).astype("Int64").astype("string")
    w1 = served[served.t == "2011-12"].set_index(["plot_id", "production_obs"])
    got = w1.loc[pd.MultiIndex.from_arrays([plot[on].values, obs[on].values])]
    np.testing.assert_allclose(got.Quantity.astype(float).values, (g[on] / 1000).values, rtol=0, atol=1e-12)
    assert got.Derivation.astype("string").str.contains(KPG, regex=False).all()
    s11 = _raw("2013-14", "sect11_ph_w2.dta")
    k, g = _num(s11["ph_s11q03_a"]), _num(s11["ph_s11q03_b"])
    on = k.isna() & (g > 0)
    assert int(on.sum()) == 3 and round(float(g[on].sum()) / 1000, 3) == 0.054
    w2 = served[served.t == "2013-14"]
    w2 = w2[w2.Derivation.astype("string").str.contains(KPG, regex=False).fillna(False)]
    for holder, code, grams in zip(s11.loc[on, "holder_id"].map(format_id).astype(str),
                                   _num(s11.loc[on, "crop_code"]).astype("Int64"), g[on]):
        row = w2[(w2.crop_code.astype("Int64") == code).fillna(False)
                 & (w2.plot_id.str.startswith(holder + "_")
                    | (w2.production_obs == f"reported:s11:{holder}:{code}"))]
        assert len(row) == 1, (holder, code)
        assert float(row.Quantity_sold.iloc[0]) == pytest.approx(grams / 1000, abs=1e-12)
        assert row.Unit_sold.iloc[0] == "Kg"


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_a_sale_in_another_unit_says_its_unit(served, wave):
    """A row holding a sale quantity serves it in u, or in Unit_sold under the key."""
    g = served[(served.t == wave) & (served.plot_id != FARM)]
    q = g.Quantity_sold.astype(float).gt(0)
    k = g.Derivation.astype("string").str.contains(SQU, regex=False).fillna(False)
    assert g.loc[q, "Unit_sold"].notna().all()
    assert (g.loc[q & ~k, "Unit_sold"] == g.loc[q & ~k, "u"]).all()
    f = g[k]
    assert (f.Unit_sold.astype("string") != f.u.astype("string")).all()
    assert (f.Quantity_sold.astype(float) >= 0).all()
    # A blank value beside the quantity is a sale recorded with no value (ruling
    # 2026-12-21): its quantity is positive.
    assert (f.loc[f.Value_sold.isna(), "Quantity_sold"].astype(float) > 0).all()
    # A 0 in the sale unit is served only where section 12 records Q7 = 0 (GH #1959 (d)).
    zero = f.Quantity_sold.astype(float) == 0
    assert f.loc[zero, "Derivation"].str.contains(Q7Z, regex=False).all()


#: Ruling of 2026-12-21 on stop-question Q3: a sale recording a quantity in another unit
#: and no value is served on its section 9 row in its own unit, Value_sold NA, under
#: sale-quantity-in-sale-unit.  Measured cold (node step efu-q23b): W2 section 12 2, W3
#: section 12 3, W4 section 11 4, W5 section 11 1; W1 none (its sale is in Kg).
NO_VALUE = {"2013-14": 2, "2015-16": 3, "2018-19": 4, "2021-22": 1}


@pytest.mark.requires_s3
def test_a_sale_with_no_value_serves_its_quantity(served):
    f = _keyed(served, SQU)
    f = f[f.Value_sold.isna()]
    assert {str(t): int(n) for t, n in f.groupby("t").size().items()} == NO_VALUE
    assert (f.plot_id != FARM).all() and (f.Quantity_sold.astype(float) > 0).all()
    assert (f.Unit_sold.astype("string") != f.u.astype("string")).all()
    # A section 12 sale's row carries the section 12 stamp as well as the key.
    s12 = f[f.t.isin(["2013-14", "2015-16"])]
    assert s12.Derivation.str.contains("Ethiopia::crop_production::sect12-sale-period", regex=False).all()


@pytest.mark.requires_s3
def test_a_q7_zero_is_zero_kg(served):
    f = _keyed(served, Q7Z)
    assert len(f)
    assert (f.Quantity_sold.astype(float) == 0).all() and (f.Unit_sold == "Kg").all()
    assert (f.Value_sold.astype(float) > 0).all()


@pytest.mark.requires_s3
@pytest.mark.parametrize("key,wave", [(KPG, "2011-12"), (KPG, "2013-14"), (BPD, "2011-12"),
                                      (SQU, "2013-14"), (SQU, "2015-16"), (SQU, "2018-19"),
                                      (SQU, "2021-22"), (Q7Z, "2011-12"), (Q7Z, "2013-14")])
def test_inputs_return_the_lines_of_the_keyed_rows(served, key, wave):
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        x = ll.Country("Ethiopia").derivation_inputs(key, wave=wave).reset_index()
    assert list(x.columns[:3]) == ["t", "i", "j"]
    keyed = _keyed(served, key, wave)
    assert len(keyed)
    assert set(zip(keyed.i.astype(str), keyed.j.astype(str))) <= set(zip(x.i.astype(str), x.j.astype(str)))


#: Measured cold 2026-12-21 (node step efu-h1959a, base 857a5ebc2): rows carrying each key,
#: per wave.  A movement is a data change to explain, not a pin to bump.  The grams ruling
#: of 2026-12-21 (a blank KILOS beside GRAMS is 0 kilos) adds 12 W1 field rows and 3 W2
#: rows to KPG, one of them a Sun Flower sale of 14 g in Kg on a Kunna row (SQU too).  The
#: no-value ruling of the same day adds NO_VALUE's 2 / 3 / 4 / 1 rows to SQU.
KEYED = {
    KPG: {"2011-12": 829, "2013-14": 182},
    BPD: {"2011-12": 239},
    SQU: {"2013-14": 2023, "2015-16": 739, "2018-19": 364, "2021-22": 419},
    Q7Z: {"2011-12": 2, "2013-14": 2},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("key", list(KEYED))
def test_rows_carrying_each_key(served, key):
    got = _keyed(served, key).groupby("t").size()
    assert {str(t): int(n) for t, n in got.items()} == KEYED[key]


@pytest.mark.requires_s3
def test_what_the_construction_leaves_value_only(served):
    """A positive sale value with no sale quantity, on a section 9 field row:
    2,020 / 736 / 361 / 420 W2-W5 before (W1 1, unchanged).  What remains is a sale whose
    line records no quantity in a recorded unit, or a sale in two units
    (``hh-crop-sale-two-units``)."""
    g = served[(served.plot_id != FARM) & ~served.production_obs.str.startswith("reported:s12:")]
    vo = g[g.Value_sold.astype(float).gt(0) & g.Quantity_sold.isna()]
    assert {str(t): int(n) for t, n in vo.groupby("t").size().items()} == {
        "2011-12": 1, "2013-14": 1, "2018-19": 1, "2021-22": 2}
