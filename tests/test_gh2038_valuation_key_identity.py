"""GH #2038: the food valuations keep key identities exact and do not pool
unidentified places.

Two defects, both reproduced by the issue's synthetic frame:

* a nullable integer key (``u`` or ``v``) with a missing value went through
  ``Index.to_numpy()`` as float64, so codes above 2**53 rounded together and
  the cell pooled two units or two clusters;
* a blank cluster or place label (``''``) formed a local cell of its own,
  where a null falls through to the next step.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    ValuationLadderWarning, _geo_key_tokens, _identified, _key_values,
    food_acquired_valued)

BIG = [2**53, 2**53 + 1, 2**53, None]


def _issue_frame():
    return pd.DataFrame(dict(
        t="1", i=list("abcd"), v=list("abcd"), j="Rice", u="bag",
        s=["purchased", "purchased", "produced", "purchased"],
        Quantity=[1., 2., 3., 4.], Expenditure=[40., 200., None, 2000.]))


def _value(frame, **kw):
    f = frame.set_index(list("tivjus"))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ValuationLadderWarning)
        return food_acquired_valued(f, "median_price", threshold=2, **kw).Expenditure.iloc[2]


@pytest.mark.parametrize("key,expected", [("u", 120.0), ("v", 300.0)])
@pytest.mark.parametrize("dtype", ["Int64", "string", "object"])
def test_an_integer_code_keeps_its_identity(key, expected, dtype):
    """The issue's table: Int64 gave 210 for both keys; the string spelling
    gave the right value.  Every encoding now agrees."""
    labels = pd.array(BIG, dtype=dtype) if dtype != "object" else np.array(BIG, dtype=object)
    assert _value(_issue_frame().assign(**{key: labels})) == pytest.approx(expected)


@pytest.mark.parametrize("blank", ["", "   ", None])
def test_a_blank_cluster_is_no_cluster(blank):
    """'' used to pool a, b and c into one local cell (210); a null fell
    through to the national cell (300)."""
    assert _value(_issue_frame().assign(v=[blank, blank, blank, "D"])) == pytest.approx(300.0)


def test_key_values_returns_exact_objects_for_a_nullable_level():
    f = _issue_frame().assign(u=pd.array(BIG, dtype="Int64")).set_index(list("tivjus"))
    out = _key_values(f, "u")
    assert out.dtype == object and list(out[:3]) == [2**53, 2**53 + 1, 2**53]
    assert pd.isna(out[3])
    plain = _key_values(f, "Quantity")                # a numpy column is unchanged
    assert plain.dtype == np.float64
    assert _key_values(f, "absent") is None


def test_identified_and_tokens():
    values = ["R1", "", "  ", None, np.nan, pd.NA, "R1"]
    assert _identified(values).tolist() == [True, False, False, False, False, False, True]
    tokens = _geo_key_tokens(values)
    assert tokens[0] == tokens[6] == "R1"
    assert len(set(tokens[1:6])) == 5                  # every unidentified value is unique


def test_a_blank_geo_column_warns_like_a_null_one():
    """The coarser rung's 'resolved to nothing' count covers a blank label."""
    f = _issue_frame().set_index(list("tivjus"))
    idx = pd.MultiIndex.from_tuples([("1", x) for x in "abcd"], names=["t", "v"])
    geo = pd.DataFrame({"Region": ["", "", "", "R2"]}, index=idx)
    with pytest.warns(ValuationLadderWarning, match="resolved to nothing for 3 of 4"):
        out = food_acquired_valued(f, "median_price", threshold=2, geo=geo)
    assert out.Expenditure.iloc[2] == pytest.approx(300.0)


@pytest.mark.parametrize("dtype", ["int64", "Int64"])
@pytest.mark.parametrize("rung", ["median_price", "purchase_gap_median"])
def test_a_partial_join_keeps_area_codes_exact(dtype, rung):
    """Cluster d is absent from the map, so the join puts a null in 'Area';
    the codes of a and b must not round together through float64."""
    f = _issue_frame()
    if rung == "purchase_gap_median":          # c becomes a purchase gap
        f = f.assign(s="purchased", Expenditure=[40., 200., 0., 2000.])
    f = f.set_index(list("tivjus"))
    idx = pd.MultiIndex.from_tuples([("1", x) for x in "abc"], names=["t", "v"])
    geo = pd.DataFrame({"Area": pd.array([2**53, 2**53 + 1, 2**53], dtype=dtype)},
                       index=idx)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ValuationLadderWarning)
        kw = {"threshold": 2} if rung == "median_price" else {}
        out = food_acquired_valued(f, rung, geo=geo, **kw)
        text = food_acquired_valued(f, rung, geo=geo.astype(str), **kw)
    assert out.Expenditure.iloc[2] == text.Expenditure.iloc[2]
    if rung == "median_price":
        assert out.Expenditure.iloc[2] == pytest.approx(300.0)   # was 210


@pytest.mark.parametrize("dtype", ["int64", "Int64"])
def test_the_purchase_gap_area_cell_keeps_its_codes(dtype):
    """The purchase-gap ladder's own join (the second ``reindex`` site).
    c's cluster has no donor, so its gap is filled at 'Area': the three a's
    (10 each).  Household d's cluster is absent from the map, so the join
    puts a null in 'Area'; through float64 the b's code would merge with
    the a's and the cell would give 55."""
    hh = ["a1", "a2", "a3", "b1", "b2", "b3", "c", "d"]
    f = pd.DataFrame(dict(
        t="1", i=hh, v=hh, j="Rice", u="bag", s="purchased", Quantity=1.,
        Expenditure=[10., 10., 10., 100., 100., 100., 0., 50.])).set_index(list("tivjus"))
    idx = pd.MultiIndex.from_tuples([("1", x) for x in hh[:7]], names=["t", "v"])
    area = [2**53] * 3 + [2**53 + 1] * 3 + [2**53]
    geo = pd.DataFrame({"Area": pd.array(area, dtype=dtype)}, index=idx)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ValuationLadderWarning)
        out = food_acquired_valued(f, "purchase_gap_median", geo=geo)
        text = food_acquired_valued(f, "purchase_gap_median", geo=geo.astype(str))
    assert out.Expenditure.iloc[6] == pytest.approx(10.0)
    assert text.Expenditure.iloc[6] == pytest.approx(10.0)
