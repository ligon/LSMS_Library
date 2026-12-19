"""Niger EHCVM 2018–19 purchase prices and S05 quotes (GH #1995).

Run with Python in an authorized checkout for aggregate JSON. All thresholds
and the donor exclusion below are diagnostics. No source or served row changes.
"""
import json
import re
import runpy
import unicodedata
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


WAVE = "2018-19"
CELL = ["product", "unit_size"]


def _mapping():
    return runpy.run_path(str(countries_root() / "Niger" / WAVE / "_" / "mapping.py"))


def _screen(purchases, quotes, keys):
    """Require five quoting clusters. Each quote is for one item of that size."""
    reference = quotes.groupby(keys).agg(
        maximum=("Price", "max"), median=("Price", "median"),
        readings=("Price", "size"), clusters=("v", "nunique"))
    matched = purchases.join(reference, on=keys, validate="many_to_one")
    return matched.loc[matched.clusters.ge(5) & matched.maximum.gt(0)].copy()


def _high(matched, threshold=10):
    return matched.loc[matched.unit_value.gt(threshold * matched.maximum)]


def _description(label):
    text = str(label).strip()
    try:
        text = text.encode("latin1").decode("utf8")
    except UnicodeError:
        pass
    return re.sub("[^a-z0-9]", "", unicodedata.normalize("NFD", text.lower()))


def _native_quotes():
    # Keep the same raw-copy and repeated-slot rules as the served S05
    # table (#823). Preserve codes through the helper's label arguments.
    root = countries_root() / "Niger"
    path = root / WAVE / "Data" / "s05_co_ner2018.dta"
    raw = get_dataframe(path, convert_categoricals=False)
    labels = get_dataframe(path)
    expand = runpy.run_path(str(root / "_" / "niger.py"))["_s05_community_prices"]
    items = {int(c): str(int(c)) for c in raw.s05q01.unique()}
    units = {int(c): str(int(c)) for c in raw.s05q02.unique()}
    quotes = expand(raw, labels, items, units)
    quotes = quotes.assign(product=quotes.j.astype(int), unit_size=quotes.u.astype(int))
    # A narrower sensitivity excludes unequal native product descriptions.
    # Codes 23 (beef, damaged ligature) and 39 (smoked catfish,
    # adjective ending) are spelling variants in the two dictionaries.
    household = get_dataframe(root / WAVE / "Data" / "s07b_me_ner2018.dta",
                              categories_only=True)["s07bq01"]
    market = get_dataframe(path, categories_only=True)["s05q01"]
    compatible = {code for code in items if code in {23, 39}
                  or _description(household[code]) == _description(market[code])}
    return quotes, compatible


def _sensitivity(mapper, frame, local, exclude):
    """Keep direct purchases fixed. Withdraw selected donor bills only on a copy."""
    probe = frame.copy()
    probe.loc[exclude, "s07bq08"] = np.nan
    revised = mapper["derive_flagged_purchase_local_median"](probe)
    assert revised.index.equals(local.index)
    exposed = ((local.level.eq("cluster") & local.cluster_reports.ne(revised.cluster_reports))
               | (local.level.eq("region") & local.region_reports.ne(revised.region_reports)))
    changed = ~np.isclose(local.Expenditure, revised.Expenditure,
                          equal_nan=True, rtol=1e-12, atol=1e-8)
    return {
        "donors_withdrawn": int(exclude.sum()),
        "valued_rows_using_these_pools": int(exposed.sum()),
        "revaluations_changed": int(changed.sum()),
        "new_missing": int((local.Expenditure.notna() & revised.Expenditure.isna()).sum()),
        "original_changed_XOF": float(local.loc[changed, "Expenditure"].sum()),
        "remaining_changed_XOF": float(revised.loc[changed, "Expenditure"].sum()),
    }


def _summary(rows):
    return {"rows": len(rows), "XOF": float(rows.Expenditure.sum())}


def price_diagnostic():
    """Reconcile release purchase amounts before screening or inspecting donors."""
    mapper = _mapping()
    co = ll.Country("Niger")
    inputs = co.derivation_inputs(mapper["LOCAL_MEDIAN_KEY"], wave=WAVE)
    frame = inputs.reset_index(drop=True)
    raw = mapper["_computed_raw"]().reset_index(drop=True)
    np.testing.assert_array_equal(raw.s07bq01, frame.s07bq01)
    quantity = mapper["_purchased_quantity"](frame)
    before = pd.Series(mapper["_value_876"](frame))
    local = mapper["derive_flagged_purchase_local_median"](frame)
    amount = before.copy()
    amount.loc[local.index] = local.Expenditure
    positive = (quantity > 0) & amount.gt(0)
    estimates = pd.Series(amount.to_numpy(), index=inputs.index)[positive.to_numpy()]
    acquired = co.food_acquired(waves=[WAVE]).reset_index()
    purchased = acquired.loc[acquired.s.eq("purchased") & acquired.Expenditure.gt(0)].copy()
    served = purchased.set_index(list(inputs.index.names)).Expenditure
    assert estimates.index.is_unique and served.index.is_unique and len(estimates) == len(served)
    np.testing.assert_allclose(estimates, served.reindex(estimates.index), rtol=1e-12, atol=1e-8)

    # Public keys and independent native product, unit and size keys.
    prices = co.community_prices(waves=[WAVE]).reset_index()
    assert prices.Quantity.eq(1).all()
    purchased["unit_value"] = purchased.Expenditure / purchased.Quantity
    public = _screen(purchased, prices, ["t", "j", "u"])
    quotes, compatible = _native_quotes()
    np.testing.assert_array_equal(np.sort(prices.Price), np.sort(quotes.Price))
    sales = pd.DataFrame({
        "product": raw.s07bq01, "unit_size": 10 * raw.s07bq03b + raw.s07bq03c,
        "Expenditure": amount, "Quantity": quantity, "flagged": frame.flagged,
    }).loc[positive]
    assert raw.loc[positive, "s07bq03b"].eq(raw.loc[positive, "s07bq07b"]).all()
    assert raw.loc[positive, "s07bq03c"].eq(raw.loc[positive, "s07bq07c"]).all()
    sales["unit_value"] = sales.Expenditure / sales.Quantity
    matched = _screen(sales, quotes, CELL)
    narrower = matched.loc[matched["product"].isin(compatible)]
    high = _high(matched)
    for native, api in [(matched, public), (high, _high(public))]:
        household_keys = api.set_index(list(inputs.index.names)).index
        assert len(native) == len(api)
        assert inputs.index[native.index].isin(household_keys).all()
    assert high.index.equals(_high(narrower).index)
    direct = high.loc[~high.flagged]
    assigned = high.loc[high.flagged]
    # Evaluate *all* potential donors at their own last-purchase unit,
    # including reports with no positive served purchase of their own.
    donors = pd.DataFrame({
        "product": raw.s07bq01, "unit_size": 10 * raw.s07bq07b + raw.s07bq07c,
        "unit_value": raw.s07bq08 / raw.s07bq07a.where(raw.s07bq07a.gt(0)),
        "region": frame.s00q01,
    }).loc[~frame.flagged & raw.s07bq07a.gt(0) & raw.s07bq08.gt(0)
           & raw.s07bq07b.notna() & raw.s07bq07c.notna()]
    high_donors = _high(_screen(donors, quotes, CELL))
    exclude = frame.index.isin(high_donors.index)
    # Trace the propagation example with the registered counts and price.
    carp = assigned.loc[assigned["product"].eq(36) & assigned.unit_size.eq(1472)]
    assert len(carp) == 1
    target = carp.index[0]
    pool = donors.loc[donors["product"].eq(36) & donors.unit_size.eq(1472)
                      & donors.region.eq(frame.at[target, "s00q01"])]
    assert local.at[target, "level"] == "region"
    assert local.at[target, "region_reports"] == len(pool)
    assert local.at[target, "unit_value"] == pool.unit_value.median()
    # Export only aggregates. No input keys, household IDs or area codes.
    return {
        "all_purchases": _summary(purchased), "quotes": len(quotes),
        "matched": _summary(matched), "compatible": _summary(narrower),
        "over_10x": _summary(high), "compatible_over_10x": _summary(_high(narrower)),
        "over_20x": _summary(_high(matched, 20)),
        "households": int(_high(public).i.nunique()),
        "clusters": int(frame.loc[high.index, "grappe"].nunique()),
        "regions": int(frame.loc[high.index, "s00q01"].nunique()),
        "eligible_donors": len(donors),
        "direct": _summary(direct), "assigned": _summary(assigned),
        "by_product": {int(k): {**_summary(rows), "assigned": int(rows.flagged.sum())}
                       for k, rows in high.groupby("product")},
        "direct_by_item_and_size": [
            {"product": int(k), "unit_size": int(u), **_summary(rows),
             "median_last_bill": float(raw.loc[rows.index, "s07bq08"].median()),
             "median_last_quantity": float(raw.loc[rows.index, "s07bq07a"].median()),
             "median_unit_value": float(rows.unit_value.median()),
             "quotes": int(rows.readings.iloc[0]), "maximum_quote": float(rows.maximum.iloc[0])}
            for (k, u), rows in direct.groupby(CELL)],
        "medium_carp": {
            "regional_donors": len(pool),
            "high_donors": len(pool.index.intersection(high_donors.index)),
            "median_XOF": float(pool.unit_value.median()),
            "previous_876_XOF": float(before.loc[carp.index].sum()),
            "assigned_XOF": float(carp.Expenditure.sum()),
            "quotes": int(carp.readings.iloc[0]),
            "median_quote": float(carp["median"].iloc[0]),
            "maximum_quote": float(carp.maximum.iloc[0]),
        },
        "donor_sensitivity": _sensitivity(mapper, frame, local, exclude),
    }


def test_screen_requires_distinct_clusters_and_matches_item_and_size():
    quotes = pd.DataFrame({
        "product": 36, "unit_size": 1472, "v": [1, 1, 2, 3, 4, 5], "Price": 100.,
    })
    cases = pd.DataFrame({"product": [36, 36, 36, 44], "unit_size": [1472, 1472, 1471, 1472],
                          "unit_value": [1000., 1001., 2000., 2000.]})
    assert _screen(cases, quotes.iloc[:-1], CELL).empty
    assert _high(_screen(cases, quotes, CELL)).index.tolist() == [1]


def test_two_high_reports_determine_three_donor_fallback():
    mapper = _mapping()
    frame = pd.DataFrame({
        "grappe": [1, 2, 3, 4], "s00q01": 1, "s07bq01": 36,
        "s07bq03a": 1., "s07bq03b": "Unit", "s07bq03c": "Medium",
        "s07bq04": 0., "s07bq05": 0., "s07bq07a": [1., 1., 1., 1 / 3],
        "s07bq07b": "Unit", "s07bq07c": "Medium",
        "s07bq08": [500., 100_000., 100_000., 100.],
    })
    frame["flagged"] = mapper["computed_last_purchase_rows"](frame.s07bq07a)
    original = frame.copy()
    local = mapper["derive_flagged_purchase_local_median"](frame)
    assert local.index.tolist() == [3]
    assert local.at[3, "cluster_reports"] == 0 and local.at[3, "region_reports"] == 3
    assert local.at[3, "level"] == "region" and local.at[3, "Expenditure"] == 100_000.
    result = _sensitivity(mapper, frame, local, frame.s07bq08.eq(100_000))
    assert result["new_missing"] == result["revaluations_changed"] == 1
    pd.testing.assert_frame_equal(frame, original)


@pytest.mark.requires_s3
def test_held_niger_purchases_and_donors():
    stats = price_diagnostic()
    assert stats["all_purchases"]["rows"] == 63911
    assert stats["all_purchases"]["XOF"] == pytest.approx(46636756.04, abs=.01)
    assert stats["matched"]["rows"] == 46912 and stats["compatible"]["rows"] == 44647
    assert stats["over_10x"] == stats["compatible_over_10x"] == {"rows": 44, "XOF": 4876750.}
    assert stats["over_20x"] == {"rows": 41, "XOF": 4839250.}
    assert stats["direct"] == {"rows": 43, "XOF": 4776750.}
    assert stats["assigned"] == {"rows": 1, "XOF": 100000.}
    assert stats["eligible_donors"] == 70933
    assert stats["donor_sensitivity"] == {
        "donors_withdrawn": 43, "valued_rows_using_these_pools": 1,
        "revaluations_changed": 1, "new_missing": 1,
        "original_changed_XOF": 100000., "remaining_changed_XOF": 0.,
    }
    carp = stats["medium_carp"]
    assert carp["high_donors"] == 2 and carp["regional_donors"] == 3
    assert (carp["quotes"], carp["median_quote"], carp["maximum_quote"]) == (38, 745., 1500.)
    assert carp["previous_876_XOF"] == pytest.approx(323.75)


if __name__ == "__main__":
    # Ordinary API warnings can contain household keys. Retain counts only.
    with warnings.catch_warnings(record=True) as caught:
        report = price_diagnostic()
    report["warning_count"] = len(caught)
    print(json.dumps(report, indent=2, allow_nan=False))
