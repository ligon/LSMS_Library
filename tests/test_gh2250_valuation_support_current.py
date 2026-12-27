"""valuation_support(current=) country slicing and normalized area-label guards (issue 2250)."""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library import transformations as tr
from lsms_library.food_audit import valuation_support


def _food(*rows, country_level=None, country_attr=None):
    df = pd.DataFrame(rows, columns=[
        "t", "i", "v", "j", "u", "s", "Quantity", "Expenditure"
    ]).set_index(["t", "i", "v", "j", "u", "s"])
    if country_level is not None:
        df = pd.concat({country_level: df}, names=["country"])
    if country_attr is not None:
        df.attrs["country"] = country_attr
    return df


def _buy(hh, price, *, v="A", t="1", q=1.0):
    return (t, hh, v, "rice", "kg", "purchased", q, price)


def _own(hh, *, v="A", t="1", q=1.0):
    return (t, hh, v, "rice", "kg", "produced", q, None)


def _multi_country_current(rows, *, country_as_column=False):
    df = pd.DataFrame(rows, columns=["country", "t", "i", "District"])
    if country_as_column:
        return df.set_index(["t", "i"])
    return df.set_index(["country", "t", "i"])


@pytest.mark.parametrize("country_as_column", [False, True])
def test_current_slices_to_food_country_and_ignores_other_countries_verdicts(country_as_column):
    # Issue 2250 item 1's four synthetic cross-country collisions:
    # - r_tza_only is located only under Tanzania ('Y' != Malawi donors' 'X')
    #   -> must read 'unknown' for Malawi, never 'elsewhere';
    # - r_both has Malawi 'X' and Tanzania 'Z' -> must read 'same', never 'unknown';
    # - country column must never become a current_country_support column.
    food = _food(
        _buy("d1", 10.0),
        _buy("d2", 12.0),
        _own("r_tza_only"),
        _own("r_both"),
        country_attr="Malawi",
    )
    current = _multi_country_current([
        ("Malawi", "1", "d1", "X"),
        ("Malawi", "1", "d2", "X"),
        ("Tanzania", "1", "r_tza_only", "Y"),
        ("Malawi", "1", "r_both", "X"),
        ("Tanzania", "1", "r_both", "Z"),
    ], country_as_column=country_as_column)

    audit = valuation_support(food, threshold=2, current=current)
    imputed = audit.rows.loc[audit.rows.ValuationSource.eq("median_price")]
    assert imputed.current_District_support.tolist() == ["unknown", "same"]
    assert "current_country_support" not in audit.rows.columns
    assert "country" not in set(audit.by_current_area["area"])
    # Valued amounts and defaults remain identical to food_acquired_valued.
    expected = tr.food_acquired_valued(food, "median_price", threshold=2)
    pd.testing.assert_frame_equal(expected, audit.rows[expected.columns], check_exact=True)


def test_current_with_only_other_country_rows_is_refused():
    # Donors and recipient present only under Tanzania for a Malawi food frame.
    food = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"), country_attr="Malawi")
    tza_only = _multi_country_current([
        ("Tanzania", "1", "d1", "X"),
        ("Tanzania", "1", "d2", "X"),
        ("Tanzania", "1", "r1", "X"),
    ])
    with pytest.raises(ValueError, match="no rows for country 'Malawi'"):
        valuation_support(food, threshold=2, current=tza_only)


def test_multi_country_current_without_food_country_is_refused():
    food = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"))
    pooled = _multi_country_current([
        ("Malawi", "1", "d1", "X"),
        ("Tanzania", "1", "r1", "X"),
    ])
    with pytest.raises(ValueError, match="specify the country on the food input"):
        valuation_support(food, threshold=2, current=pooled)

    single_country = _multi_country_current([
        ("Tanzania", "1", "d1", "X"),
        ("Tanzania", "1", "d2", "X"),
        ("Tanzania", "1", "r1", "X"),
    ])
    with pytest.raises(ValueError, match="specify the country on the food input"):
        valuation_support(food, threshold=2, current=single_country)


def test_country_object_and_country_index_level_both_select_their_slice():
    acquired = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"))
    geo = pd.DataFrame({"t": ["1"], "v": ["A"], "Region": ["R"]}).set_index(["t", "v"])

    class NamedSurvey:
        name = "Malawi"

        def food_acquired(self, waves):
            return acquired

        def _valuation_geo(self, waves):
            return geo

    pooled = _multi_country_current([
        ("Malawi", "1", "d1", "X"),
        ("Malawi", "1", "d2", "X"),
        ("Malawi", "1", "r1", "X"),
        ("Tanzania", "1", "r1", "Y"),
    ])
    from_obj = valuation_support(NamedSurvey(), waves=["1"], threshold=2, current=pooled)
    assert from_obj.rows.current_District_support.iloc[-1] == "same"

    with_level = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"), country_level="Malawi")
    from_lvl = valuation_support(with_level, threshold=2, current=pooled)
    assert from_lvl.rows.current_District_support.iloc[-1] == "same"


@pytest.mark.parametrize("a_label, b_label", [
    ("X", "X "),
    ("X", "x"),
    (10, 10.0),
    (10, "10"),
    ("01", "1"),
])
def test_colliding_normalized_area_spellings_are_refused(a_label, b_label):
    food = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"), country_attr="Malawi")
    current = pd.DataFrame(
        {"t": ["1", "1", "1"], "i": ["d1", "d2", "r1"], "District": pd.Series([a_label, a_label, b_label], dtype=object)}
    ).set_index(["t", "i"])
    with pytest.raises(ValueError, match="Distinct current= 'District' labels share a normalized spelling"):
        valuation_support(food, threshold=2, current=current)


def test_large_distinct_integer_area_codes_do_not_collide_via_float_or_decimal_context():
    import decimal

    food = _food(_buy("d1", 10.0), _buy("d2", 12.0), _own("r1"), country_attr="Malawi")
    big = 10**34 + 1
    current = pd.DataFrame(
        {"t": ["1", "1", "1"], "i": ["d1", "d2", "r1"], "District": pd.Series([big, str(big), big + 1], dtype=object)}
    ).set_index(["t", "i"])
    with decimal.localcontext() as ctx:
        ctx.prec = 4
        ctx.traps[decimal.Inexact] = True
        with pytest.raises(ValueError, match="Distinct current= 'District' labels share a normalized spelling"):
            valuation_support(food, threshold=2, current=current)
        distinct = pd.DataFrame(
            {"t": ["1", "1", "1"], "i": ["d1", "d2", "r1"], "District": pd.Series([big, big, big + 1], dtype=object)}
        ).set_index(["t", "i"])
        audit = valuation_support(food, threshold=2, current=distinct)
    assert audit.rows.current_District_support.iloc[-1] == "elsewhere"
