"""GH #2210: Metrology's public estimator on the SALE role of crop_production.

Ruling 2026-12-21: ``Metrology.capeau_dercon_sales`` packs
``('crop_production', 'sale')`` from ``Quantity_sold``, ``Value_sold``,
``Unit_sold`` and ``Condition_sold`` at ``stage='farmgate'``; it takes the food
entry point's ``eligible`` / ``holdout`` / ``groups``; holding out a household
withholds every one of its sales; the manifest counts admitted sales and
sellers; harvest is never touched; it works for a crop that cannot be
converted to kilograms; and a sale value estimated from other households is
kept out (the #2147 donor rule, as #2016 applies it to purchases).

The synthetic frame is the issue's: ten maize sellers observed once, several
sales by one seller, an unsold harvest, crops harvested fresh and sold dried,
six kilogram sales that anchor maize, and plantain sold only by the bunch.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library.metrology import Metrology
from lsms_library.metrology._fit_sales import SALE_DONOR_CLASSES

INDEX = ["t", "v", "i", "plot_id", "crop", "u", "condition"]
SALE = ("crop_production", "sale")
W = "2019-20"
KEY = "Testland::crop_production::sale-value-from-neighbours"


#: Every crop_production key touching a column the sale fit reads
#: (Quantity_sold, Value_sold, Unit_sold, Condition_sold), read 2026-12-21.
#: None estimates a sale's amount from other households.  Malawi's
#: sale-basis-* and contradiction-price-* keys use other households' prices to
#: choose which harvest row and which basis a sale attaches to; the amount
#: stays the seller's own.  The two that OVERRULE the sale's own basis are
#: classified in ``_fit_sales.SALE_DONOR_CLASSES`` (Q2210-3, ruling
#: 2026-12-21) and are not listed here.
#:
#: The last four are registered by the Ethiopia follow-up (issue 1959, branch
#: sweep/ethiopia-followup-20261221), listed here so either merge order
#: passes.  Each serves the seller's own answer: KILOS + GRAMS / 1000 of the
#: same answer; BIRR + DECIMAL / 100 of the same answer; the sale's own
#: quantity in the sale's own unit, which Unit_sold names (nothing converted);
#: a recorded Q7 = 0 served as 0 kg beside a positive value (a report, never
#: an observation: the fit admits only a positive quantity and value).
#:
#: Tanzania's r1-short-sale-kg-hundredfold (issue 2097, S2-Q7 (a); listed by
#: ruling 2026-12-22, so its 76 sales train the fit): an own-record
#: correction.  Round 1's short-rains sale kilograms are divided by 100 only
#: where the household's own sale, harvest and sale value make the division
#: fit; nothing is taken from other households.
#:
#: Own evidence is not the same window: Mali's tree-sale-window and Niger's
#: dry-season-sale-window are the seller's own answers whose quantity and
#: value may cover different periods, and they train the fit (review of
#: #2261, finding 1; disclosed in docs/guide/metrology.md, "Crop sales").
REVIEWED_OWN_SALE_KEYS = frozenset({
    "Benin::crop_production::hh-crop-sale-single-row",
    "Burkina_Faso::crop_production::hh-crop-sale-single-row",
    "CotedIvoire::crop_production::hh-crop-sale-single-row",
    "Ethiopia::crop_production::sect12-sale-period",
    "Ethiopia::crop_production::permanent-crop-12-month-window",
    "Ethiopia::crop_production::hh-crop-sale-single-row",
    "Ethiopia::crop_production::hh-crop-sale-records-summed",
    "Ethiopia::crop_production::hh-crop-sale-two-units",
    "GhanaLSS::crop_production::9b-sale-amount-per-unit",
    "Malawi::crop_production::sale-basis-unknown-wildcard",
    "Malawi::crop_production::sale-basis-from-price",
    "Malawi::crop_production::sale-basis-not-applicable",
    "Malawi::crop_production::sale-basis-no-reference",
    "Malawi::crop_production::contradiction-price-sale",
    "Malawi::crop_production::sale-basis-unresolved",
    "Malawi::crop_production::sale-other-unit-single-row",
    "Mali::crop_production::tree-sale-window",
    "Mali::crop_production::hh-crop-sale-single-row",
    "Niger::crop_production::dry-season-sale-window",
    "Niger::crop_production::hh-crop-sale-single-row",
    "Nigeria::crop_production::hh-crop-sale-single-row",
    "Nigeria::crop_production::hh-crop-sale-records-summed",
    "Nigeria::crop_production::hh-crop-sale-two-units",
    "Senegal::crop_production::hh-crop-sale-single-row",
    "Tanzania::crop_production::hh-crop-sale-single-row",
    "Togo::crop_production::hh-crop-sale-single-row",
    "Ethiopia::crop_production::kilos-plus-grams",
    "Ethiopia::crop_production::birr-plus-decimal",
    "Ethiopia::crop_production::sale-quantity-in-sale-unit",
    "Ethiopia::crop_production::sect12-q7-zero-sold",
    "Tanzania::crop_production::r1-short-sale-kg-hundredfold",
    # GH #2847 (2027-01-01): the household's own "No", recorded under a sibling code of
    # the crop; the row holds 0 / 0 and no price.
    "Malawi::crop_production::no-sale-sibling-code",
})

#: The columns the sale fit reads from a row.  A key touching any of them is
#: reviewed above (the scan used to read Value_sold alone; widened 2026-12-21,
#: when it added no key on development and the three Ethiopia keys above).
SALE_COLUMNS = {"Quantity_sold", "Value_sold", "Unit_sold", "Condition_sold"}


def _row(i, crop, u, *, plot="p1", q=5.0, sold=np.nan, value=np.nan, unit_sold=None,
         sold_state="dried", state="fresh", derivation=None):
    return {"t": W, "v": "A", "i": i, "plot_id": plot, "crop": crop, "u": u,
            "condition": state, "Quantity": q, "Quantity_sold": sold,
            "Value_sold": value, "Unit_sold": unit_sold,
            "Condition_sold": sold_state if pd.notna(sold) or pd.notna(value) else None,
            "Derivation": derivation}


def _crop(extra=()):
    rows = []
    for k in range(10):                              # ten sellers observed once
        rows.append(_row(f"s{k}", "Maize", "Sac", sold=2.0, unit_sold="Sac",
                         value=2 * 5000.0 * (1 + 0.01 * (k - 5))))
    for k in range(6):                               # the metric anchor
        rows.append(_row(f"k{k}", "Maize", "Kg", q=100.0, sold=50.0, unit_sold="Kg",
                         value=50 * 100.0))
    for p in ("p1", "p2", "p3"):                     # one seller, three sales
        rows.append(_row("m", "Maize", "Sac", plot=p, sold=1.0, unit_sold="Sac",
                         value=5000.0))
    rows.append(_row("unsold", "Maize", "Sac", q=10.0))          # an unsold harvest
    rows.append(_row("zero", "Maize", "Sac", q=10.0, sold=0.0,   # a recorded "sold none"
                     unit_sold="Sac", value=0.0))
    rows.append(_row("x", "Maize", "Sac", plot="p0", q=3.0))     # x's harvest only
    for p in ("p1", "p2"):                                       # x's two sales
        rows.append(_row("x", "Maize", "Sac", plot=p, sold=1.0, unit_sold="Sac",
                         value=6000.0))
    rows.append(_row("n", "Maize", "Sac", sold=1.0, value=5000.0))  # no sale unit
    for k in range(6):                               # no metric anchor at all
        rows.append(_row(f"b{k}", "Plantain", "Bunch", q=4.0, sold=2.0,
                         unit_sold="Bunch", value=6000.0, sold_state=None))
    rows.extend(extra)
    df = pd.DataFrame(rows).set_index(INDEX)
    for c in ("Quantity", "Quantity_sold", "Value_sold"):
        df[c] = df[c].astype("float64")
    for c in ("Unit_sold", "Condition_sold", "Derivation"):
        df[c] = df[c].astype("string")
    return df


def _fit(df, **kw):
    kw.setdefault("country", "Testland")
    kw.setdefault("currency", "UGX")
    return Metrology.capeau_dercon_sales(df, **kw)


def _flag(df, i, plot=None):
    hit = df.index.get_level_values("i") == i
    if plot is not None:
        hit &= df.index.get_level_values("plot_id") == plot
    return pd.Series(hit, index=df.index)


def _catalogue(fit):
    k = fit.conversions().drop(columns=["fit_id", "method", "version"])
    return k.sort_values(["good", "u"]).reset_index(drop=True)


# ---------------------------------------------------------------------------
# What a sale report is
# ---------------------------------------------------------------------------

def test_the_catalogue_prices_each_reported_unit():
    df = _crop()
    fit = _fit(df)
    # n records no sale unit and takes its harvest record's Sac (Q2210-2)
    harvest_sac = df.index.get_level_values("u") == "Sac"
    sold = (df.Quantity_sold.gt(0) & df.Value_sold.gt(0)).fillna(False).to_numpy()
    sacs = df[(df.Unit_sold.eq("Sac").fillna(False).to_numpy()
               | (df.Unit_sold.isna().to_numpy() & harvest_sac)) & sold]
    assert len(sacs) == 10 + 3 + 2 + 1
    expected = float(np.exp(np.mean(np.log(sacs.Value_sold / sacs.Quantity_sold))))
    k = fit.conversions().set_index(["good", "u"])
    sac = k.loc[("Maize", "Sac")]
    assert sac.native_status == "estimated"
    assert sac.native_price == pytest.approx(expected)
    assert sac.factor_status == "price_equivalent_only"   # an economic equivalent
    assert pd.isna(sac.factor)                            # never a weighing
    assert sac.price_equivalent == pytest.approx(expected / 100.0)
    price = fit.prices().set_index("good").loc["Maize"]
    assert price.price == pytest.approx(100.0) and price.unit == "kg"
    assert set(fit.prices().stage) == {"farmgate"}


def test_a_crop_with_no_metric_sale_still_has_its_price_per_unit():
    """Plantain is sold only by the bunch: no kilogram, still a monetary price."""
    fit = _fit(_crop())
    bunch = fit.conversions().set_index(["good", "u"]).loc[("Plantain", "Bunch")]
    assert bunch.native_status == "estimated"
    assert bunch.native_price == pytest.approx(3000.0)
    assert bunch.factor_status == "unanchored" and pd.isna(bunch.price_equivalent)
    assert bunch.unit == "kg"
    assert fit.prices().set_index("good").loc["Plantain"].price_status == "unanchored"


def test_the_form_is_the_condition_at_sale_never_the_harvest_condition():
    fit = _fit(_crop())
    rows = fit.measurements(SALE[0], role=SALE[1])
    maize = rows.xs("Maize", level="crop")
    assert set(maize.form) == {"dried"}
    assert set(maize.index.get_level_values("condition")) == {"fresh"}
    assert set(rows.xs("Plantain", level="crop").form) == {"unknown_condition"}


def _relabel_harvest_unit(df, i, unit):
    keys = df.index.to_frame(index=False)
    keys.loc[keys.i.eq(i), "u"] = unit
    out = df.copy()
    out.index = pd.MultiIndex.from_frame(keys)
    return out


def test_harvest_is_never_touched_but_a_missing_sale_unit():
    """Q2210-2 (ruling 2026-12-21): only `u`, only where Unit_sold is missing."""
    df = _crop()
    fit = _fit(df)
    rows = fit.measurements(SALE[0], role=SALE[1])
    # no harvest field in the report, and no row that records no sale
    assert not {"Quantity", "KgFactor", "Quantity_kg"} & set(rows.columns)
    assert not {"unsold", "zero"} & set(rows.index.get_level_values("i"))
    assert len(rows) == int((df.Quantity_sold.gt(0) | df.Value_sold.gt(0)).sum())
    # a different harvest quantity changes nothing: same reports, same fit
    other = df.assign(Quantity=df.Quantity * 7 + 1)
    assert _fit(other).fit_id == fit.fit_id
    # the sale links back to its native row
    assert ("Testland", W, "A", "m", "p2", "Maize", "Sac", "fresh") in rows.index
    # a sale naming its own unit ignores its harvest unit ...
    assert rows.xs("s0", level="i").u_source.item() == "recorded"
    moved = _fit(_relabel_harvest_unit(df, "s0", "Panier"))
    pd.testing.assert_frame_equal(_catalogue(moved), _catalogue(fit))
    # ... a sale naming none takes it, flagged, and keeps its Unit_sold missing
    n = rows.xs("n", level="i")
    assert n.u_source.item() == "harvest-record" and pd.isna(n.Unit_sold.item())
    assert n.native_unit.item() == "Sac" and n.evaluation.item() == "in_fit"
    panier = _fit(_relabel_harvest_unit(df, "n", "Panier"))
    pn = panier.measurements(SALE[0], role=SALE[1]).xs("n", level="i")
    assert pn.native_unit.item() == "Panier" and pn.u_source.item() == "harvest-record"
    assert ("Maize", "Panier") in _catalogue(panier).set_index(["good", "u"]).index


def test_a_harvest_record_naming_no_unit_lends_none():
    """A missing-unit sentinel or a currency is not a unit to borrow."""
    for i, u in (("w", "Unknown"), ("c", "Value")):
        df = _crop(extra=[_row(i, "Maize", u, sold=1.0, value=5000.0)])
        fit = _fit(df)
        o = fit.manifest["options"]
        assert o["without_unit"] == 1, u
        assert o["unit_source"] == {"recorded": 27, "harvest-record": 1, "none": 1}, u
        r = fit.measurements(SALE[0], role=SALE[1]).xs(i, level="i")
        assert pd.isna(r.u_source.item()) and r.evaluation.item() == "unknown", u


def test_the_manifest_counts_sales_and_sellers():
    fit = _fit(_crop())
    o = fit.manifest["options"]
    # 10 + 6 + 3 + 2 + 6 maize/plantain sales in their own unit, and n's in
    # its harvest record's (Q2210-2)
    assert o["sales"] == 28
    assert o["observations"] == 28
    assert o["sellers"] == 10 + 6 + 1 + 1 + 6 + 1
    assert o["without_unit"] == 0 and o["held_out"] == 0
    assert o["unit_source"] == {"recorded": 27, "harvest-record": 1, "none": 0}
    assert o["role"] == "crop_production sale"
    rows = fit.measurements(SALE[0], role=SALE[1])
    assert rows.xs("n", level="i").evaluation.item() == "in_fit"


# ---------------------------------------------------------------------------
# Holdouts and groups
# ---------------------------------------------------------------------------

def test_holding_out_a_household_withholds_every_one_of_its_sales():
    """Flag x's HARVEST-only row: both of x's sales leave the fit and are checked."""
    df = _crop()
    fit = _fit(df, holdout=_flag(df, "x", "p0"))
    o = fit.manifest["options"]
    assert (o["held_out"], o["held_out_sellers"], o["observations"]) == (2, 1, 26)
    rows = fit.measurements(SALE[0], role=SALE[1])
    x = rows.xs("x", level="i")
    assert set(x.evaluation) == {"held_out"}
    assert set(x.check_status) == {"compared"}
    assert x.check_ratio.to_numpy() == pytest.approx(6000.0 / x.native_price.to_numpy())
    assert rows.check_ratio.notna().sum() == 2       # nobody else is checked
    # the catalogue is the one the other sellers alone give
    without = df[df.index.get_level_values("i") != "x"]
    pd.testing.assert_frame_equal(_catalogue(fit), _catalogue(_fit(without)))


def test_groups_extend_the_holdout_across_households():
    df = _crop()
    groups = pd.Series(np.where(df.index.get_level_values("i").isin(["x", "m"]),
                                "family-1", df.index.get_level_values("i")),
                       index=df.index).astype(object)
    fit = _fit(df, holdout=_flag(df, "x", "p0"), groups=groups)
    o = fit.manifest["options"]
    assert (o["held_out"], o["held_out_sellers"]) == (5, 1)
    assert set(fit.measurements(SALE[0], role=SALE[1]).xs("m", level="i").evaluation) == {"held_out"}


def test_eligible_narrows_the_fit():
    df = _crop()
    eligible = pd.Series(df.index.get_level_values("crop") == "Maize", index=df.index)
    fit = _fit(df, eligible=eligible)
    assert fit.manifest["options"]["observations"] == 22
    k = fit.conversions().set_index(["good", "u"])
    assert (("Plantain", "Bunch") not in k.index
            or k.loc[("Plantain", "Bunch")].native_status != "estimated")


def test_a_sale_on_an_incomplete_key_is_left_out_and_counted():
    """Burkina Faso 2014 has 8 sales on lines with no v: they cannot be attached."""
    df = _crop()
    keys = df.index.to_frame(index=False)
    hit = keys.i.eq("s0")
    keys.loc[hit, "v"] = pd.NA
    df.index = pd.MultiIndex.from_frame(keys)
    fit = _fit(df)
    o = fit.manifest["options"]
    assert o["incomplete_keys"] == 1 and o["sales"] == 27
    assert "s0" not in set(fit.measurements(SALE[0], role=SALE[1]).index.get_level_values("i"))
    assert _fit(_crop()).manifest["options"]["incomplete_keys"] == 0


def _feature(**countries):
    """A Feature()-shaped frame: a leading `country` level and the crop as `j`."""
    return pd.concat(countries, names=["country"]).rename_axis(index={"crop": "j"})


def test_a_feature_frame_fits_as_its_country_frame():
    """#2210 asks for "a Country or Feature crop_production frame"."""
    df = _crop()
    one, feat = _fit(df), _fit(_feature(Testland=df), country=None)
    pd.testing.assert_frame_equal(_catalogue(one), _catalogue(feat))
    drop = ["fit_id", "method", "version"]
    pd.testing.assert_frame_equal(
        one.prices().drop(columns=drop, errors="ignore"),
        feat.prices().drop(columns=drop, errors="ignore"))
    m = feat.measurements(SALE[0], role=SALE[1])
    assert {"country", "j"} <= set(m.index.names)
    with pytest.raises(ValueError, match="already specified"):
        _fit(_feature(Testland=df))                # the country named twice


def test_a_feature_frame_keeps_countries_apart():
    """The same household id in two countries is two sellers and two groups."""
    df = _crop()
    feat = _feature(Aland=df, Bland=df)
    hold = pd.Series((feat.index.get_level_values("country") == "Aland")
                     & (feat.index.get_level_values("i") == "x"), index=feat.index)
    fit = _fit(feat, country=None, holdout=hold)
    o = fit.manifest["options"]
    base = _fit(df).manifest["options"]
    assert o["sellers"] == 2 * base["sellers"] - 1
    assert o["held_out"] == 2 and o["held_out_sellers"] == 1
    m = fit.measurements(SALE[0], role=SALE[1]).reset_index()
    held = m[m.evaluation.eq("held_out")]
    assert set(held.country) == {"Aland"} and set(held.i) == {"x"}


def test_misaligned_arguments_are_refused():
    df = _crop()
    with pytest.raises(ValueError):
        _fit(df, holdout=_flag(df, "x").iloc[::-1])
    with pytest.raises(ValueError):
        _fit(df.drop(columns="Value_sold"))
    with pytest.raises(ValueError):
        _fit(df.assign(Quantity_sold=np.nan, Value_sold=np.nan))


# ---------------------------------------------------------------------------
# The donor rule (#2147 / #2016) on sale values
# ---------------------------------------------------------------------------

def _with_estimated_sale():
    return _crop(extra=[_row("d", "Maize", "Sac", sold=1.0, unit_sold="Sac",
                             value=50000.0, derivation=KEY)])


def test_a_sale_value_estimated_from_others_trains_nothing(monkeypatch):
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    fit = _fit(_with_estimated_sale())
    prov = fit.manifest["options"]["provenance"]
    assert prov["nondonor"] == 1 and prov["excluded_from_eligible"] == 1
    assert prov["nondonor_by_key"] == {KEY: 1}
    assert fit.manifest["options"]["observations"] == 28
    assert fit.measurements(SALE[0], role=SALE[1]).xs("d", level="i").evaluation.item() == "unknown"
    pd.testing.assert_frame_equal(_catalogue(fit), _catalogue(_fit(_crop())))


def test_an_unregistered_key_trains_and_is_named():
    fit = _fit(_with_estimated_sale())
    prov = fit.manifest["options"]["provenance"]
    assert prov["nondonor"] == 0 and prov["unclassified_by_key"] == {KEY: 1}
    assert fit.manifest["options"]["observations"] == 29


def test_a_supplied_eligible_governs(monkeypatch):
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df = _with_estimated_sale()
    fit = _fit(df, eligible=pd.Series(True, index=df.index))
    prov = fit.manifest["options"]["provenance"]
    assert prov["applied"] is False and prov["admitted_by_eligible"] == 1
    assert fit.manifest["options"]["observations"] == 29


# Ruling Q-S2-1 (2026-12-22), as #2016 for purchases: eligible= governs
# training only, validate_non_donors= governs validation.

def _trained_and_held():
    """Two flagged sales: d can train, h's household is held out."""
    df = _crop(extra=[_row("d", "Maize", "Sac", sold=1.0, unit_sold="Sac",
                           value=50000.0, derivation=KEY),
                      _row("h", "Maize", "Sac", sold=1.0, unit_sold="Sac",
                           value=7000.0, derivation=KEY)])
    return df, _flag(df, "h")


def _evaluation(fit, i):
    return fit.measurements(SALE[0], role=SALE[1]).xs(i, level="i").evaluation.item()


DEFAULT_RECORD_KEYS = {"rule", "classes", "sale_classes", "applied", "sales_by_key",
                       "nondonor", "nondonor_by_key", "unclassified_by_key",
                       "excluded_from_eligible", "excluded_from_validation"}


def test_the_default_record_is_the_one_before_the_split(monkeypatch):
    """A default call keeps its manifest, and so its fit ID."""
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df, held = _trained_and_held()
    fit = _fit(df, holdout=held)
    prov = fit.manifest["options"]["provenance"]
    assert set(prov) == DEFAULT_RECORD_KEYS
    assert (prov["applied"], prov["excluded_from_eligible"],
            prov["excluded_from_validation"]) == (True, 1, 1)
    assert fit.manifest["options"]["observations"] == 28
    assert (_evaluation(fit, "d"), _evaluation(fit, "h")) == ("unknown", "unknown")


def test_eligible_governs_training_only(monkeypatch):
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df, held = _trained_and_held()
    fit = _fit(df, holdout=held, eligible=pd.Series(True, index=df.index))
    prov = fit.manifest["options"]["provenance"]
    assert prov["applied"] is False
    assert prov["admitted_by_eligible"] == 1 and prov["excluded_from_validation"] == 1
    assert "validation_targets" not in prov and "excluded_from_eligible" not in prov
    assert fit.manifest["options"]["observations"] == 29        # d trains
    assert _evaluation(fit, "d") == "in_fit"
    assert _evaluation(fit, "h") == "unknown"                    # h is not checked
    assert fit.measurements(SALE[0], role=SALE[1]).check_ratio.notna().sum() == 0


def test_validate_non_donors_admits_them_as_validation_targets_only(monkeypatch):
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df, held = _trained_and_held()
    fit = _fit(df, holdout=held, validate_non_donors=True)
    prov = fit.manifest["options"]["provenance"]
    assert prov["applied"] is True
    assert prov["excluded_from_eligible"] == 1 and prov["validation_targets"] == 1
    assert "excluded_from_validation" not in prov
    assert fit.manifest["options"]["observations"] == 28        # training keeps the rule
    pd.testing.assert_frame_equal(_catalogue(fit), _catalogue(_fit(df, holdout=held)))
    assert _evaluation(fit, "d") == "unknown"
    h = fit.measurements(SALE[0], role=SALE[1]).xs("h", level="i")
    assert h.evaluation.item() == "held_out" and h.check_status.item() == "compared"
    assert h.check_ratio.item() == pytest.approx(7000.0 / h.native_price.item())


def test_both_switches_fit_and_check_as_without_the_keys(monkeypatch):
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df, held = _trained_and_held()
    both = _fit(df, holdout=held, eligible=pd.Series(True, index=df.index),
                validate_non_donors=True)
    plain = _fit(df.assign(Derivation=pd.NA).astype({"Derivation": "string"}), holdout=held)
    assert "provenance" not in plain.manifest["options"]
    assert both.manifest["options"]["observations"] == plain.manifest["options"]["observations"] == 29
    pd.testing.assert_frame_equal(_catalogue(both), _catalogue(plain))
    a = both.measurements(SALE[0], role=SALE[1])
    b = plain.measurements(SALE[0], role=SALE[1])
    pd.testing.assert_series_equal(a.evaluation, b.evaluation)
    pd.testing.assert_series_equal(a.check_ratio, b.check_ratio)


@pytest.mark.parametrize("value", [1, "yes", None, np.bool_(True)])
def test_validate_non_donors_must_be_a_bool(value):
    with pytest.raises(TypeError, match="validate_non_donors"):
        _fit(_crop(), validate_non_donors=value)


# Three cases the review of #2288 (finding 1) found untested: a wrong split
# passed every test above.  Each test below fails for one such version.

def test_validate_non_donors_leaves_ordinary_held_out_sales_checked(monkeypatch):
    """The switch adds the flagged sales; it takes no ordinary one away."""
    monkeypatch.setitem(T.PURCHASE_GAP_DONOR_CLASSES, KEY, "estimated-from-others")
    df, held = _trained_and_held()
    held = held | _flag(df, "k0")
    for switch in (False, True):
        assert _evaluation(_fit(df, holdout=held, validate_non_donors=switch), "k0") == "held_out"


def test_a_narrowing_eligible_does_not_reach_validation():
    """eligible= governs training only: a held-out sale the mask leaves out of
    training is still checked."""
    df = _crop()
    held = _flag(df, "k0")
    fit = _fit(df, holdout=held, eligible=~held)
    assert _evaluation(fit, "k0") == "held_out"


def test_validate_non_donors_admits_this_fits_own_classes():
    """Malawi's two keys (SALE_DONOR_CLASSES) are the only flagged sales the
    corpus holds; the switch admits them as validation targets too."""
    df = _crop(extra=[_row("h", "Maize", "Sac", sold=1.0, unit_sold="Sac", value=7000.0,
                           derivation="Malawi::crop_production::contradiction-price-harvest")])
    held = _flag(df, "h")
    assert _evaluation(_fit(df, holdout=held), "h") == "unknown"
    assert _evaluation(_fit(df, holdout=held, validate_non_donors=True), "h") == "held_out"


def test_every_registered_crop_sale_key_is_reviewed():
    """No crop_production key touching a sale column estimates a sale from
    other households today (reviewed 2026-12-21: each attaches, windows, sums,
    denominates or reads in full the household's own answer).  A new such key
    fails here until it is reviewed, and classified in
    ``transformations.PURCHASE_GAP_DONOR_CLASSES`` (or, for this fit only,
    ``_fit_sales.SALE_DONOR_CLASSES``) if it is not the seller's own
    evidence."""
    import yaml
    from lsms_library.paths import countries_root
    found = set()
    for path in sorted(countries_root().glob("*/_/derivations.yml")):
        for key, entry in (yaml.safe_load(path.read_text()) or {}).items():
            if ("::crop_production::" in str(key) and isinstance(entry, dict)
                    and SALE_COLUMNS & set(entry.get("columns") or [])):
                found.add(str(key))
    assert found, "no crop sale key found: the scan is broken"
    unreviewed = {k for k in found - REVIEWED_OWN_SALE_KEYS - set(SALE_DONOR_CLASSES)
                  if T._purchase_gap_donor_class(k) is None}
    assert not unreviewed, sorted(unreviewed)
    # the fit's own classes name registered keys, never the shared map's
    assert set(SALE_DONOR_CLASSES) <= found
    assert not set(SALE_DONOR_CLASSES) & set(T.PURCHASE_GAP_DONOR_CLASSES)
    assert not set(SALE_DONOR_CLASSES) & REVIEWED_OWN_SALE_KEYS


OVERRULED = "Malawi::crop_production::contradiction-price-harvest"
CONFIRMED = "Malawi::crop_production::contradiction-price-sale"


def test_a_sale_whose_own_basis_other_prices_overrule_trains_nothing():
    """Q2210-3 (ruling 2026-12-21): Malawi's 106 sales whose shelled/unshelled
    answer other households' prices overrule leave the training set under the
    #2016 donor rule; a sale whose answer the prices CONFIRM still trains."""
    over = _row("o", "Maize", "Sac", sold=1.0, unit_sold="Sac", value=50000.0,
                 derivation=OVERRULED + "+Malawi::crop_production::hh-crop-sale-single-row")
    conf = _row("c", "Maize", "Sac", sold=1.0, unit_sold="Sac", value=5000.0,
                derivation=CONFIRMED)
    fit = _fit(_crop(extra=[over, conf]))
    prov = fit.manifest["options"]["provenance"]
    assert prov["nondonor"] == 1 and prov["excluded_from_eligible"] == 1
    assert prov["nondonor_by_key"] == {OVERRULED: 1}
    assert prov["sale_classes"] == {k: "suspect-lot" for k in SALE_DONOR_CLASSES}
    assert OVERRULED not in prov["unclassified_by_key"]
    assert prov["unclassified_by_key"][CONFIRMED] == 1
    assert fit.manifest["options"]["observations"] == 29
    rows = fit.measurements(SALE[0], role=SALE[1])
    assert rows.xs("o", level="i").evaluation.item() == "unknown"
    assert rows.xs("c", level="i").evaluation.item() == "in_fit"
    # the overruled sale is not evidence: the catalogue is the one without it
    pd.testing.assert_frame_equal(_catalogue(fit), _catalogue(_fit(_crop(extra=[conf]))))
    # a supplied eligible still governs
    df = _crop(extra=[over, conf])
    assert _fit(df, eligible=pd.Series(True, index=df.index)).manifest[
        "options"]["observations"] == 30


# ---------------------------------------------------------------------------
# Real data, cache-gated: Malawi 2019-20
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def malawi_2019():
    from lsms_library.country import Country
    try:
        cp = Country("Malawi").crop_production(waves=["2019-20"])
    except FileNotFoundError as exc:                                  # pragma: no cover
        pytest.skip(f"Malawi 2019-20 unavailable: {type(exc).__name__}: {exc}")
    return cp


@pytest.mark.requires_s3
def test_malawi_sales_fit_and_withhold_a_household(malawi_2019):
    cp = malawi_2019
    sale = np.asarray(cp.Quantity_sold.gt(0).fillna(False)
                      | cp.Value_sold.gt(0).fillna(False), dtype=bool)
    hh = cp.index.get_level_values("i")[sale][0]
    hold = pd.Series(np.asarray(cp.index.get_level_values("i") == hh, dtype=bool),
                     index=cp.index)
    names = cp.index.names
    market = None if ("m" in names or "v" in names) else "country"
    fit = Metrology.capeau_dercon_sales(cp, country="Malawi", holdout=hold, market=market)
    o = fit.manifest["options"]
    assert o["sales"] + o["incomplete_keys"] == int(sale.sum())
    assert 0 < o["observations"] <= o["sales"] and o["sellers"] > 0
    rows = fit.measurements(SALE[0], role=SALE[1])
    assert set(rows.xs(hh, level="i").evaluation) == {"held_out"}
    assert o["held_out"] == int((sale & hold.to_numpy()).sum())
    assert not {"Quantity", "KgFactor", "Quantity_kg"} & set(rows.columns)


# ---------------------------------------------------------------------------
# Q2210-6 (ruling 2026-12-21): a cell whose sized sales state two dimensions
# ---------------------------------------------------------------------------

def _tins(n, crop="Maize", sold_state="dried", tag="t"):
    """Sales in a unit stating a VOLUME, in the same crop-form cell."""
    return [_row(f"{tag}{k}", crop, "Tin (20 lts)", q=4.0, sold=1.0,
                 unit_sold="Tin (20 lts)", value=20 * 90.0, sold_state=sold_state)
            for k in range(n)]


def test_the_majority_dimension_prices_a_cell_whose_sized_sales_disagree():
    """Six Kg sales and two in a 20-litre tin: the sacks go to kg (the
    majority), the tins keep their own litres and are not converted."""
    fit = _fit(_crop(extra=_tins(2)))
    m = fit.measurements(SALE[0], role=SALE[1])
    sac = m[m.native_unit.eq("Sac")]
    assert set(sac.unit) == {"kg"} and set(sac.evaluation) == {"in_fit"}
    tin = m[m.native_unit.eq("Tin (20 lts)")]
    assert set(tin.unit) == {"L"}                     # the minority: own dimension
    k = fit.conversions().set_index(["good", "u"])
    assert k.loc[("Maize", "Sac")].native_status == "estimated"
    assert k.loc[("Maize", "Sac")].unit == "kg"
    assert k.loc[("Maize", "Tin (20 lts)")].unit == "L"   # never a density
    o = fit.manifest["options"]
    assert o["dimension_ties"] == {"cells": 0, "sales": 0}
    assert o["dimensions"].startswith("majority")
    # the same sales under the food rule leave the sacks without a target
    from lsms_library.metrology import _fit_food
    df = _crop(extra=_tins(2))
    sales = df[(df.Quantity_sold.gt(0) | df.Value_sold.gt(0)).fillna(False).to_numpy()]
    req = pd.DataFrame({"country": "Testland", "good": sales.index.get_level_values("crop"),
                        "form": sales.Condition_sold.fillna("unknown_condition").to_numpy(),
                        "stage": "farmgate", "u": sales.Unit_sold.to_numpy()},
                       index=sales.index).astype("string")
    amounts = pd.DataFrame({"Quantity": sales.Quantity_sold, "Expenditure": sales.Value_sold})
    admit = pd.Series(sales.Unit_sold.notna().to_numpy(), index=sales.index)
    unique = _fit_food._dimensions(req, amounts, admit)
    major = _fit_food._dimensions(req, amounts, admit, rule="majority")
    sacs = sales.Unit_sold.eq("Sac").fillna(False).to_numpy()
    assert unique[sacs].isna().all() and set(major[sacs]) == {"kg"}
    tins = sales.Unit_sold.eq("Tin (20 lts)").fillna(False).to_numpy()
    assert set(unique[tins]) == set(major[tins]) == {"L"}
    with pytest.raises(ValueError):
        _fit_food._dimensions(req, amounts, admit, rule="plurality")


def test_an_exact_tie_converts_to_neither_dimension_and_is_counted():
    """Plantain: two Kg sales and two 20-litre tins, bunches unweighed."""
    kg = [_row(f"pk{k}", "Plantain", "Kg", q=10.0, sold=5.0, unit_sold="Kg",
               value=5 * 300.0, sold_state=None) for k in range(2)]
    fit = _fit(_crop(extra=kg + _tins(2, crop="Plantain", sold_state=None, tag="pt")))
    m = fit.measurements(SALE[0], role=SALE[1])
    bunch = m[m.native_unit.eq("Bunch")]
    assert len(bunch) == 6 and bunch.unit.isna().all()
    assert fit.manifest["options"]["dimension_ties"] == {"cells": 1, "sales": 6}
    k = fit.conversions().set_index(["good", "u"])
    assert (("Plantain", "Bunch") not in k.index
            or k.loc[("Plantain", "Bunch")].native_status != "estimated")
    # one more Kg sale breaks the tie
    kg3 = kg + [_row("pk2", "Plantain", "Kg", q=10.0, sold=5.0, unit_sold="Kg",
                     value=5 * 300.0, sold_state=None)]
    fit3 = _fit(_crop(extra=kg3 + _tins(2, crop="Plantain", sold_state=None, tag="pt")))
    m3 = fit3.measurements(SALE[0], role=SALE[1])
    assert set(m3[m3.native_unit.eq("Bunch")].unit) == {"kg"}
    assert fit3.manifest["options"]["dimension_ties"] == {"cells": 0, "sales": 0}


def test_a_held_out_household_casts_no_vote_on_the_dimension():
    """The majority is counted over the ADMITTED sized sales (review of #2261,
    finding 4).  Six Kg sales and two 20-litre tins send the sacks to kg; hold
    out every Kg seller and only the tins vote, so the sacks go to litres.  A
    held-out sale must not choose the dimension of the cell it is checked
    against."""
    df = _crop(extra=_tins(2))
    assert set(_fit(df).measurements(SALE[0], role=SALE[1])
               .loc[lambda m: m.native_unit.eq("Sac")].unit) == {"kg"}
    kg_sellers = pd.Series(df.index.get_level_values("i").str.fullmatch(r"k\d"),
                           index=df.index)
    assert kg_sellers.sum() == 6
    fit = _fit(df, holdout=kg_sellers)
    m = fit.measurements(SALE[0], role=SALE[1])
    assert set(m[m.native_unit.eq("kg")].evaluation) == {"held_out"}   # the six Kg sales
    sac = m[m.native_unit.eq("Sac")]
    assert set(sac.unit) == {"L"} and set(sac.evaluation) == {"in_fit"}
    assert set(m[m.native_unit.eq("Tin (20 lts)")].unit) == {"L"}
    assert fit.manifest["options"]["dimension_ties"] == {"cells": 0, "sales": 0}


def test_the_food_entry_point_keeps_the_unique_rule():
    """Two kg purchases and one litre: a basket gets no target (food default)."""
    records = [("a", "Kg", 1.0, 80.0), ("b", "Kg", 2.0, 170.0), ("c", "Litre", 1.0, 90.0),
               ("d", "basket", 1.0, 400.0), ("e", "basket", 2.0, 1250.0),
               ("f", "basket", 1.0, 500.0)]
    rows = pd.DataFrame(records, columns=["i", "u", "Quantity", "Expenditure"])
    rows = rows.assign(t="2019-20", v="A", j="millet", s="purchased", visit=1)
    rows = rows.set_index(["i", "t", "v", "j", "u", "s", "visit"])
    rows.attrs["country"] = "Uganda"
    rows = rows.astype({"Quantity": "Float64", "Expenditure": "Float64"})
    fit = Metrology.capeau_dercon(rows, currency="UGX")
    m = fit.measurements("food_acquired", role="acquisition")
    assert m[m.native_unit.eq("basket")].unit.isna().all()
    assert set(m[m.native_unit.isin(["Kg", "kg"])].unit) == {"kg"}


def test_held_out_sales_show_harvest_conflicts_without_touching_the_fit(tmp_path):
    """The harvest label and the price unit can disagree by construction (#2128)."""
    extras = [_row("h", "Maize", u, plot=p, sold=1.0, value=5000.0, unit_sold="Sac")
              for p, u in [("refused", "Gram"), ("used", "Sack (100 kg)"),
                           ("ordinary", "Kg"), ("volume", "Litre"),
                           ("survey", "Sack (50 kg)"), ("unsized", "Sac")]]
    df = _crop(extra=extras)
    plot = df.index.get_level_values("plot_id")
    df["KgFactor"] = plot.map({"refused": 100.0, "used": 1.0, "ordinary": 1.0})
    df["Quantity_kg"] = np.where(plot == "survey", 2.0, np.nan)
    fit = _fit(df, holdout=_flag(df, "h"))
    saved = tmp_path / "sales.json"
    fit.save(saved)
    plain = fit.measurements(SALE[0], role=SALE[1])
    factors = T.harvest_kg_factors(df).iloc[::-1].reorder_levels(INDEX[::-1])
    original = factors.copy()
    result = fit.measurements(SALE[0], role=SALE[1], harvest_factors=factors)
    pd.testing.assert_frame_equal(factors, original)
    pd.testing.assert_frame_equal(result[plain.columns], plain)
    assert result.attrs == plain.attrs == {"fit_id": fit.fit_id}
    check = result.xs("h", level="i").reset_index().set_index("plot_id")
    assert check.check_status.eq("compared").all()
    assert check.native_unit.eq("Sac").all()
    assert check.check_ratio.to_numpy() == pytest.approx(5000.0 / check.native_price.to_numpy())
    assert check.loc["refused", "harvest_kg_reported_refused"] == 100.0
    assert check.loc["refused", "harvest_kg_reported_refused_reason"] == "off_label"
    assert check.loc["refused", "harvest_kg_label"] == pytest.approx(0.001)
    assert check.loc["refused", "harvest_kg_label_ratio"] == pytest.approx(1.0)
    assert not check.loc["refused", "harvest_kg_used_off_label"]
    assert check.loc["used", "harvest_KgFactorSource"] == "reported"
    assert check.loc["used", "harvest_kg_per_unit"] == 1.0
    assert check.loc["used", "harvest_kg_label_ratio"] == pytest.approx(0.01)
    assert check.loc["used", "harvest_kg_used_off_label"]
    assert not check.loc["ordinary", "harvest_kg_used_off_label"]
    assert check.loc["survey", "harvest_kg_survey_off_label"]
    assert check.loc[["volume", "unsized", "survey"], "harvest_kg_used_off_label"].isna().all()
    assert check.loc[["ordinary", "volume", "unsized"], "harvest_kg_survey_off_label"].isna().all()
    assert str(check.harvest_kg_used_off_label.dtype) == "boolean"
    reopened = Metrology.open(saved, expected_id=fit.fit_id)
    pd.testing.assert_frame_equal(reopened.measurements(SALE[0], role=SALE[1]), plain)
    pd.testing.assert_frame_equal(reopened.measurements(
        SALE[0], role=SALE[1], harvest_factors=factors), result)


def test_harvest_factors_require_complete_unambiguous_survey_keys():
    df = _crop()
    factors = T.harvest_kg_factors(df)
    fit = _fit(df)

    def read(f, **kwargs):
        return fit.measurements(SALE[0], role=SALE[1], harvest_factors=f, **kwargs)

    with pytest.raises(TypeError, match="DataFrame"):
        read(factors.kg_per_unit)
    with pytest.raises(ValueError, match="diagnostic columns"):
        read(factors.drop(columns="kg_label"))
    with pytest.raises(ValueError, match="diagnostic columns"):
        read(pd.concat([factors, factors[["kg_label"]]], axis=1))
    with pytest.raises(ValueError, match="unique"):
        read(pd.concat([factors, factors.iloc[:1]]))
    other = factors.copy()
    other.attrs["country"] = "Other"
    with pytest.raises(ValueError, match="same country"):
        read(other)
    with pytest.raises(ValueError, match="index levels"):
        read(factors.rename_axis(index={"condition": "incorrect"}))
    with pytest.raises(ValueError, match="missing a selected sale"):
        read(factors.iloc[1:])
    with pytest.raises(ValueError, match="missing a selected sale"):
        read(pd.concat({"Other": factors}, names=["country"]))
    with pytest.raises(ValueError, match="only to crop_production sales"):
        fit.measurements("food_acquired", role="acquisition", harvest_factors=factors)
    empty = read(factors.iloc[:0], waves=[])
    assert empty.empty and "harvest_kg_label" in empty


def test_feature_harvest_factors_follow_country_and_only_need_selected_sales():
    feat = _feature(Aland=_crop(), Bland=_crop())
    fit = _fit(feat, country=None)
    country = feat.index.get_level_values("country")
    # Give a sack on the same local key a different measured mass in each country.
    feat["KgFactor"] = np.where(feat.index.get_level_values("i") == "s0",
                                np.where(country == "Aland", 40.0, 55.0), np.nan)
    factors = T.harvest_kg_factors(feat)
    selected = factors.loc[country == "Aland"]
    options = dict(role="sale", countries=["Aland"], waves=[W])
    with pytest.raises(ValueError, match="country"):
        fit.measurements("crop_production", harvest_factors=selected.droplevel("country"), **options)
    full = fit.measurements("crop_production", role="sale", harvest_factors=factors.iloc[::-1])
    sack = full.xs("s0", level="i").harvest_kg_per_unit
    assert sack.xs("Aland", level="country").item() == 40.0
    assert sack.xs("Bland", level="country").item() == 55.0
    directly = fit.measurements("crop_production", harvest_factors=selected, **options)
    pd.testing.assert_frame_equal(directly, full.xs("Aland", level="country", drop_level=False))


def test_no_survey_label_verdict_from_a_volume_or_an_overridden_mass():
    extra = [_row("h", "Maize", u, plot=p, sold=1.0, value=5000.0, unit_sold="Sac")
             for p, u in [("vol", "Litre"), ("mass", "Sack (50 kg)")]]
    df = _crop(extra=extra)
    df["Quantity_kg"] = np.where(df.index.get_level_values("i") == "h", 500.0, np.nan)
    factors = T.harvest_kg_factors(df, volume_as_mass=True, unit_kg={"Sack (50 kg)": 1.0})
    # Both comparisons use a factor of one. Neither compares against the
    # mass on the package. The weight from the survey is still available.
    assert factors.xs("h", level="i").kg_survey_off_label.all()
    report = _fit(df).measurements(SALE[0], role=SALE[1], harvest_factors=factors)
    selected = report.xs("h", level="i")
    assert selected.harvest_kg_survey.eq(100.0).all()
    assert selected.harvest_kg_survey_off_label.isna().all()
    assert selected.harvest_kg_used_off_label.isna().all()
