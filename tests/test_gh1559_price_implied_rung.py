"""GH #1559: the OPT-IN price-implied crop kg rung.

Ruling @ligon 2026-12-21 (an override of the recommendation): build it, as a
new ``KgFactorSource`` layer behind a keyword that defaults off.  The factor is
the reference the report-only screens already compute
(``quantity_audit._sale_price_reference``, GH #1559 / #1755) -- the median
sale price per unit over the median sale price per kilogram, state-matched
first, at least 5 sales each side, spread at most 10 -- and it is never
re-implemented in ``transformations``.  Four properties are pinned here:

* OFF IS INERT: with the keyword off (the default) the frames are exactly the
  frames they were; the only trace of the rung is a ``price_implied: 0`` in
  the ``kg_factor_sources`` partition, as ``shipped`` has with no table;
* LAST RESORT: it serves only a row every other layer left on ``none``, so it
  never serves where a survey total, a reported, shipped, survey-median,
  metric or declared factor exists;
* REFUSED EVIDENCE IS NOT REPLACED: a row whose own reported or shipped
  weight the screen refused is withheld, and counted;
* CATCH-ALLS ARE REFUSED: a country's "other, specify" unit is never priced
  (Q1559-6, ruling 2026-12-21, a per-country list);
* THE CEILING IS THE UNIT CLASS'S: an offer above ``KG_FACTOR_MAX`` is refused
  and counted, except on a cart or a granary (Q1559-1, ruling 2026-12-21,
  building the 2026-12-13 unit-class ceiling for this rung only);
* DISCLOSED per row (``kg_price_*``) and in ``attrs['kg_price_implied']``.

The synthetic frames are the #1755 test's Niger shape: a Tiya sells at 500
where a kilogram sells at 200, so a Tiya weighs 2.5 kg.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library import quantity_audit as Q
from lsms_library.transformations import (
    KG_FACTOR_LAYERS,
    KG_FACTOR_MAX,
    KG_PRICE_IMPLIED_ATTR,
    PRICE_IMPLIED_CART_MAX_KG,
    harvest_kg,
    harvest_kg_factors,
    yield_kg,
)

INDEX = ["t", "i", "plot_id", "crop", "u", "condition"]
PRICE_COLUMNS = ["kg_price_implied", "kg_price_rung", "kg_price_n_unit",
                 "kg_price_n_kg", "kg_price_unit_price", "kg_price_kg_price",
                 "kg_price_refused_reason"]


def _row(i, u, *, t="2017-18", crop="Mil", condition="unknown_condition",
         q=np.nan, factor=np.nan, kg=np.nan, sold=np.nan, value=np.nan,
         unit_sold=None, plot="1_1", condition_sold=None):
    return {"t": t, "i": i, "plot_id": plot, "crop": crop, "u": u,
            "condition": condition, "Quantity": q, "KgFactor": factor,
            "Quantity_kg": kg, "Quantity_sold": sold, "Value_sold": value,
            "Unit_sold": unit_sold, "Condition_sold": condition_sold}


def _frame(rows, country=None):
    df = pd.DataFrame(rows).set_index(INDEX)
    for c in ("Quantity", "KgFactor", "Quantity_kg", "Quantity_sold", "Value_sold"):
        df[c] = df[c].astype("float64")
    if country is not None:
        df.attrs["country"] = country
    if country == "Malawi":
        # These synthetic donors each reported a single affirmative, paired sale (#2775).
        donors = df.Quantity_sold.gt(0) & df.Value_sold.gt(0)
        df.loc[donors, "Sale_gate"] = "yes"
        df.loc[donors, "Sale_coverage"] = "complete"
    return df


def _market(t="2017-18", crop="Mil", *, kg_price=200.0, tiya_price=500.0,
            n_kg=10, n_tiya=10, condition="unknown_condition"):
    rows = []
    for k in range(n_kg):
        p = kg_price * (1 + 0.01 * (k - n_kg / 2))
        rows.append(_row(f"mkg{k}", "Kg", t=t, crop=crop, q=10.0, sold=10.0,
                         value=10.0 * p, unit_sold="Kg", condition=condition,
                         condition_sold=condition))
    for k in range(n_tiya):
        p = tiya_price * (1 + 0.01 * (k - n_tiya / 2))
        rows.append(_row(f"mti{k}", "Kg", t=t, crop=crop, q=10.0, sold=10.0,
                         value=10.0 * p, unit_sold="Tiya", condition=condition,
                         condition_sold=condition))
    return rows


def _harvests(n=6, **kw):
    return [_row(f"h{k}", "Tiya", q=10.0, **kw) for k in range(n)]


def _src(f):
    return dict(zip(f.index.get_level_values("i"), f["KgFactorSource"]))


# ---------------------------------------------------------------------------
# Off is inert
# ---------------------------------------------------------------------------

def test_off_by_default_is_exactly_off():
    df = _frame(_market() + _harvests())
    default = harvest_kg_factors(df)
    off = harvest_kg_factors(df, price_implied=False)
    pd.testing.assert_frame_equal(default, off)
    assert default.attrs == off.attrs
    assert not set(PRICE_COLUMNS) & set(default.columns)
    assert KG_PRICE_IMPLIED_ATTR not in default.attrs
    assert default.attrs["kg_factor_sources"]["price_implied"] == 0
    assert set(_src(default)[f"h{k}"] for k in range(6)) == {"none"}
    hk = harvest_kg(df)
    pd.testing.assert_frame_equal(hk, harvest_kg(df, price_implied=False))
    assert KG_PRICE_IMPLIED_ATTR not in hk.attrs


def test_off_never_computes_the_reference(monkeypatch):
    """Off, the reference is not even called: nothing it could do reaches a frame."""
    def boom(*a, **k):
        raise AssertionError("the price reference ran with price_implied off")
    monkeypatch.setattr(Q, "_sale_price_reference", boom)
    df = _frame(_market() + _harvests())
    harvest_kg_factors(df)
    harvest_kg(df)


def test_the_keyword_must_be_a_bool():
    df = _frame(_market() + _harvests())
    with pytest.raises(TypeError):
        harvest_kg_factors(df, price_implied="yes")


# ---------------------------------------------------------------------------
# On: what it serves, and from what
# ---------------------------------------------------------------------------

def test_on_serves_the_screens_own_reference():
    df = _frame(_market() + _harvests())
    f = harvest_kg_factors(df, price_implied=True)
    src = _src(f)
    for k in range(6):
        assert src[f"h{k}"] == "price_implied"
    h = f.xs("h0", level="i")
    assert h["kg_per_unit"].item() == pytest.approx(2.5, rel=0.02)
    assert h["kg_price_rung"].item() == "t,j,u"
    assert h["kg_price_n_unit"].item() == 10 and h["kg_price_n_kg"].item() == 10
    # the factor IS the reference: one computation, read here and by the screens
    ref = Q._sale_price_reference(df, np.ones(len(df), dtype=bool))
    served = (f["KgFactorSource"] == "price_implied").to_numpy()
    np.testing.assert_array_equal(f["kg_per_unit"].to_numpy()[served],
                                  ref["implied"][served])
    np.testing.assert_array_equal(f["kg_price_implied"].to_numpy(),
                                  np.where(np.isfinite(ref["implied"]),
                                           ref["implied"], np.nan))
    # the partition still holds and the record counts what it served
    counts = f.attrs["kg_factor_sources"]
    assert sum(counts[layer] for layer in KG_FACTOR_LAYERS) == len(df)
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert rec["rows"] == counts["price_implied"] == 6
    assert rec["rows_with_quantity"] == 6
    assert rec["by_rung"] == {"t,j,u": 6}
    assert rec["by_wave"] == {"2017-18": 6}
    assert rec["withheld_refused"] == 0 and rec["refused_above_max"] == 0
    assert rec["refused_catch_all"] == 0 and rec["uncapped_served"] == 0
    assert f["kg_price_refused_reason"].isna().all()
    assert rec["max"] == KG_FACTOR_MAX
    assert (rec["min_reports"], rec["min_baseline"], rec["max_spread"]) == (
        Q.SURVEY_KG_PRICE_MIN_REPORTS, Q.SURVEY_KG_PRICE_MIN_BASELINE,
        Q.SURVEY_KG_PRICE_MAX_SPREAD)


def test_on_adds_exactly_the_served_kilograms():
    df = _frame(_market() + _harvests())
    off = harvest_kg(df)["Harvest_kg"].sum()
    on = harvest_kg(df, price_implied=True)
    f = harvest_kg_factors(df, price_implied=True)
    served = f["KgFactorSource"] == "price_implied"
    added = (df["Quantity"].to_numpy()[served.to_numpy()]
             * f["kg_per_unit"].to_numpy()[served.to_numpy()]).sum()
    assert on["Harvest_kg"].sum() == pytest.approx(off + added)
    assert on.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 6


def test_the_state_matched_rung_comes_first():
    rows = (_market(condition="shelled", tiya_price=500.0)
            + _market(condition="unshelled", tiya_price=1000.0)
            + _harvests(condition="unshelled"))
    f = harvest_kg_factors(_frame(rows), price_implied=True)
    h = f.xs("h0", level="i")
    assert h["kg_price_rung"].item() == "t,j,state,u"
    assert h["kg_per_unit"].item() == pytest.approx(5.0, rel=0.02)


def test_the_reference_gates_apply():
    """Four Tiya sales are too few; the rung serves nothing and says so."""
    df = _frame(_market(n_tiya=4) + _harvests())
    f = harvest_kg_factors(df, price_implied=True)
    assert set(_src(f)[f"h{k}"] for k in range(6)) == {"none"}
    assert f.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 0
    assert f.attrs[KG_PRICE_IMPLIED_ATTR]["offered"] == 0


def test_without_sales_it_serves_nothing_and_still_discloses():
    df = _frame(_harvests()).drop(columns=["Quantity_sold", "Value_sold"])
    f = harvest_kg_factors(df, price_implied=True)
    assert set(PRICE_COLUMNS) <= set(f.columns)
    assert f["kg_price_implied"].isna().all()
    assert f.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 0
    assert f.attrs["kg_factor_sources"]["price_implied"] == 0


# ---------------------------------------------------------------------------
# Never where other evidence exists
# ---------------------------------------------------------------------------

def test_never_over_a_survey_total_a_reported_or_a_metric_factor():
    rows = _market() + [
        _row("survey", "Tiya", q=10.0, kg=31.0),          # Quantity_kg
        _row("reported", "Tiya", q=10.0, factor=3.0),     # an accepted KgFactor
        _row("metric", "Sac de 100 kg", q=1.0),           # a unit stating its mass
        _row("open", "Tiya", q=10.0),                     # nothing: the rung's
        _row("sentinel", "Unknown", q=10.0),              # no unit, no factor
    ]
    df = _frame(rows)
    off = harvest_kg_factors(df)
    on = harvest_kg_factors(df, price_implied=True)
    s_off, s_on = _src(off), _src(on)
    for i in ("survey", "reported", "metric", "sentinel"):
        assert s_on[i] == s_off[i], i
        assert on.xs(i, level="i")["kg_per_unit"].item() == pytest.approx(
            off.xs(i, level="i")["kg_per_unit"].item(), nan_ok=True), i
    assert (s_off["survey"], s_off["reported"], s_off["metric"]) == (
        "survey_kg", "reported", "metric")
    assert s_on["open"] == "price_implied" and s_on["sentinel"] == "none"
    # the reference may OFFER a factor to a row it does not serve
    assert np.isfinite(on.xs("reported", level="i")["kg_price_implied"].item())
    # every row the rung did not serve is exactly what it was without it
    keep = (on["KgFactorSource"] != "price_implied").to_numpy()
    pd.testing.assert_frame_equal(on[off.columns][keep], off[keep])


def test_never_over_a_shipped_or_declared_factor():
    table = pd.DataFrame({"u": ["Tiya"], "crop": ["Mil"], "KgFactor": [2.0]}
                         ).set_index(["u", "crop"])
    df = _frame(_market() + _harvests())
    f = harvest_kg_factors(df, price_implied=True, shipped_factors=table)
    assert set(_src(f)[f"h{k}"] for k in range(6)) == {"shipped"}
    g = harvest_kg_factors(df, price_implied=True, unit_kg={"tiya": 2.2})
    assert set(_src(g)[f"h{k}"] for k in range(6)) == {"metric"}
    assert f.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 0
    assert g.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 0


def test_a_refused_weight_is_withheld_not_replaced():
    """Malawi's Ox-Cart, Mali's Charretee: refused, and not replaced by prices."""
    rows = _market() + _harvests() + [
        _row("cart", "Tiya", q=2.0, factor=1000.0),       # above KG_FACTOR_MAX
        _row("year", "Tiya", q=2.0, factor=2018.0),       # a year
    ]
    f = harvest_kg_factors(_frame(rows), price_implied=True)
    src = _src(f)
    assert src["cart"] == src["year"] == "none"
    assert np.isfinite(f.xs("cart", level="i")["kg_price_implied"].item())
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert rec["withheld_refused"] == 2
    assert rec["rows"] == 6
    assert f.attrs["kg_factor_refused"]["reported"]["rows"] == 2


def test_a_row_that_recorded_no_unit_is_never_priced():
    """No unit, nothing to be per: the reference refuses the missing-unit
    sentinel on both sides (``quantity_audit._usable_units``), as the declared
    and shipped layers refuse it, so the rung never offers such a row."""
    served = harvest_kg_factors(_frame(_market() + _harvests()), price_implied=True)
    assert set(_src(served.xs("Tiya", level="u", drop_level=False)).values()) == {"price_implied"}
    rows = _market()
    for r in rows:
        if r["Unit_sold"] == "Tiya":
            r["Unit_sold"] = "Unknown"
    df = _frame(rows + _harvests()).rename(index={"Tiya": "Unknown"}, level="u")
    f = harvest_kg_factors(df, price_implied=True)
    h = f.xs("Unknown", level="u")
    assert h["kg_price_implied"].isna().all()
    assert set(h["KgFactorSource"]) == {"none"}
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert rec["rows"] == 0 and rec["offered"] == 0


def test_an_offer_above_the_ceiling_is_refused_and_counted():
    """#1559 Q5 asked the 250 kg ceiling of the rung: 400 kg a Tiya is refused."""
    df = _frame(_market(tiya_price=200.0 * 400) + _harvests())
    f = harvest_kg_factors(df, price_implied=True)
    h = f.xs("h0", level="i")
    assert h["KgFactorSource"].item() == "none"
    assert np.isnan(h["kg_per_unit"].item())
    assert h["kg_price_implied"].item() == pytest.approx(400.0, rel=0.02)
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert rec["refused_above_max"] == 6 and rec["rows"] == 0
    assert harvest_kg(df, price_implied=True)["Harvest_kg"].sum() == pytest.approx(
        harvest_kg(df)["Harvest_kg"].sum())


def _unit_market(unit, kg_per_unit, crop="Mil", n=10):
    """Sales in *unit* priced at *kg_per_unit* kilograms of the kg price."""
    rows = _market(crop=crop, tiya_price=200.0 * kg_per_unit, n_tiya=n)
    for r in rows:
        if r["Unit_sold"] == "Tiya":
            r["Unit_sold"] = unit
    return rows


def _unit_harvests(unit, n=6, crop="Mil", **kw):
    return [_row(f"h{k}", unit, q=2.0, crop=crop, **kw) for k in range(n)]


def test_a_catch_all_unit_is_never_priced():
    """Q1559-6: Malawi's ``Other (Specify)`` names no container."""
    df = _frame(_unit_market("Other (Specify)", 3.0) + _unit_harvests("Other (Specify)"),
                country="Malawi")
    f = harvest_kg_factors(df, price_implied=True)
    h = f.xs("Other (Specify)", level="u")
    assert set(h["KgFactorSource"]) == {"none"}
    assert h["kg_price_implied"].notna().all()            # offered, and refused
    assert set(h["kg_price_refused_reason"]) == {"catch_all"}
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert rec["rows"] == 0 and rec["refused_catch_all"] == 6
    assert rec["catch_all_by_unit"] == {"Other (Specify)": 6}
    # ``Other (Specify)`` is refused in every country, listed or not (issue
    # 2457); this asserted 6 priced rows while Tanzania was judged by no list
    t = harvest_kg_factors(_frame(_unit_market("Other (Specify)", 3.0)
                                  + _unit_harvests("Other (Specify)"),
                                  country="Tanzania"), price_implied=True)
    assert t.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 0
    assert t.attrs[KG_PRICE_IMPLIED_ATTR]["refused_catch_all"] == 6
    # a frame naming no country is judged by every country's list
    n = harvest_kg_factors(_frame(_unit_market("Autre", 3.0) + _unit_harvests("Autre")),
                           price_implied=True)
    assert n.attrs[KG_PRICE_IMPLIED_ATTR]["refused_catch_all"] == 6
    # a Feature frame: each row is judged by its own country's list
    feat = pd.concat({"Malawi": _frame(_unit_market("Other (Specify)", 3.0)
                                       + _unit_harvests("Other (Specify)"), country="Malawi"),
                      "Tanzania": _frame(_unit_market("Other (Specify)", 3.0)
                                         + _unit_harvests("Other (Specify)"))},
                     names=["country"])
    g = harvest_kg_factors(feat, price_implied=True)
    by = g["KgFactorSource"].groupby(level="country").agg(lambda x: (x == "price_implied").sum())
    assert by.to_dict() == {"Malawi": 0, "Tanzania": 0}


def test_a_listed_country_is_judged_by_its_own_list_only():
    """In a Feature frame a country on the list is judged by ITS labels, not
    by every country's: Mali's catch-all ``Autre`` names a unit in Malawi's
    vocabulary only by coincidence, and Mali's cart ``Charretée`` is no
    exemption for Malawi."""
    def pair(unit, kg, country=None):
        return _frame(_unit_market(unit, kg) + _unit_harvests(unit), country=country)
    feat = pd.concat({"Malawi": pair("Autre", 3.0, "Malawi"), "Mali": pair("Autre", 3.0)},
                     names=["country"])
    g = harvest_kg_factors(feat, price_implied=True)
    by = g["KgFactorSource"].groupby(level="country").agg(lambda x: (x == "price_implied").sum())
    assert by.to_dict() == {"Malawi": 6, "Mali": 0}
    carts = pd.concat({"Malawi": pair("Charretée", 400.0, "Malawi"),
                       "Mali": pair("Charretée", 400.0)},
                      names=["country"])
    c = harvest_kg_factors(carts, price_implied=True)
    by = c["KgFactorSource"].groupby(level="country").agg(lambda x: (x == "price_implied").sum())
    assert by.to_dict() == {"Malawi": 0, "Mali": 6}
    r = c["kg_price_refused_reason"].xs("Malawi", level="country").dropna()
    assert set(r) == {"above_max"} and len(r) == 6


def test_a_catch_all_is_refused_before_its_refused_weight():
    rows = _unit_market("Autre", 3.0) + [
        _row("bad", "Autre", q=2.0, factor=1000.0), _row("ok", "Autre", q=2.0)]
    f = harvest_kg_factors(_frame(rows, country="Mali"), price_implied=True)
    r = f["kg_price_refused_reason"]
    assert r.xs("bad", level="i").item() == r.xs("ok", level="i").item() == "catch_all"
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rec["refused_catch_all"], rec["withheld_refused"]) == (2, 0)


def test_carts_and_granaries_carry_no_250_kg_cap_on_the_rung():
    """Q1559-1: Mali's Charretee at 400 kg is served; a container is not."""
    df = _frame(_unit_market("Charretée", 400.0) + _unit_harvests("Charretée"),
                country="Mali")
    f = harvest_kg_factors(df, price_implied=True)
    h = f.xs("Charretée", level="u")
    assert set(h["KgFactorSource"]) == {"price_implied"}
    assert h["kg_per_unit"].to_numpy() == pytest.approx(400.0, rel=0.02)
    assert h["kg_price_refused_reason"].isna().all()
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rec["rows"], rec["uncapped_served"], rec["uncapped_above_max"]) == (6, 6, 6)
    assert rec["uncapped_above_max_by_unit"] == {"Charretée": 6}
    assert rec["refused_above_max"] == 0
    # Benin's cart label is not Mali's: in Mali it keeps the container cap
    b = harvest_kg_factors(_frame(_unit_market("Charrette", 400.0)
                                  + _unit_harvests("Charrette"), country="Mali"),
                           price_implied=True)
    rb = b.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rb["rows"], rb["refused_above_max"]) == (0, 6)
    assert rb["above_max_by_unit"] == {"Charrette": 6}
    assert set(b["kg_price_refused_reason"].dropna()) == {"above_max"}
    # no country named: no exemption is granted on a guess
    n = harvest_kg_factors(_frame(_unit_market("Charretée", 400.0)
                                  + _unit_harvests("Charretée")), price_implied=True)
    assert n.attrs[KG_PRICE_IMPLIED_ATTR]["refused_above_max"] == 6


def test_every_other_guard_stays_on_a_cart():
    """A cart's own refused weight is still withheld, and the harvest side's
    reported-factor screen keeps its flat 250 kg (not changed by this rung)."""
    rows = _unit_market("Charretée", 400.0) + [
        _row("own", "Charretée", q=2.0, factor=400.0),     # above 250: refused
        _row("year", "Charretée", q=2.0, factor=2018.0),   # a year
        _row("open", "Charretée", q=2.0)]
    f = harvest_kg_factors(_frame(rows, country="Mali"), price_implied=True)
    src = _src(f)
    assert src["own"] == src["year"] == "none" and src["open"] == "price_implied"
    reason = f["kg_reported_refused_reason"]
    assert reason.xs("own", level="i").item() == "above_max"
    assert reason.xs("year", level="i").item() == "year_like"
    r = f["kg_price_refused_reason"]
    assert set(r.xs("own", level="i")) == set(r.xs("year", level="i")) == {"refused_evidence"}
    assert f.attrs[KG_PRICE_IMPLIED_ATTR]["withheld_refused"] == 2


def test_a_cart_offer_above_the_cart_bound_is_refused():
    """Ruling 2026-12-21: a cart is exempt from the 250 kg cap but bounded at
    682 kg, Malawi's published Ox-Cart maximum; a granary is not bounded."""
    assert PRICE_IMPLIED_CART_MAX_KG == 682.0
    df = _frame(_unit_market("Ox-Cart", 700.0) + _unit_harvests("Ox-Cart"), country="Malawi")
    f = harvest_kg_factors(df, price_implied=True)
    h = f.xs("Ox-Cart", level="u")
    assert set(h["KgFactorSource"]) == {"none"}
    assert set(h["kg_price_refused_reason"]) == {"above_cart_max"}
    assert h["kg_price_implied"].to_numpy() == pytest.approx(700.0, rel=0.02)
    rec = f.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rec["rows"], rec["refused_above_cart_max"], rec["refused_above_max"]) == (0, 6, 0)
    assert rec["above_cart_max_by_unit"] == {"Ox-Cart": 6}
    assert rec["cart_max"] == 682.0 and rec["uncapped_served"] == 0
    # a cart below the bound and above 250 is served, and counted by unit
    ok = harvest_kg_factors(_frame(_unit_market("Ox-Cart", 425.0)
                                   + _unit_harvests("Ox-Cart"), country="Malawi"),
                            price_implied=True)
    rok = ok.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rok["rows"], rok["refused_above_cart_max"]) == (6, 0)
    assert rok["uncapped_served_by_unit"] == {"Ox-Cart": 6}
    # a granary has no upper bound
    g = harvest_kg_factors(_frame(_unit_market("Grenier", 1000.0)
                                  + _unit_harvests("Grenier"), country="Mali"),
                           price_implied=True)
    rg = g.attrs[KG_PRICE_IMPLIED_ATTR]
    assert (rg["rows"], rg["refused_above_cart_max"], rg["refused_above_max"]) == (6, 0, 0)
    assert rg["uncapped_above_max_by_unit"] == {"Grenier": 6}


def test_the_cart_bound_is_inclusive(monkeypatch):
    """An offer equal to the bound is served; one just above it is refused."""
    import lsms_library.transformations as T
    df = _frame(_unit_market("Charretée", 500.0) + _unit_harvests("Charretée"), country="Mali")
    offer = harvest_kg_factors(df, price_implied=True)["kg_price_implied"].dropna()
    x = float(offer.iloc[0])
    assert (offer == x).all()
    monkeypatch.setattr(T, "PRICE_IMPLIED_CART_MAX_KG", x)
    at = harvest_kg_factors(df, price_implied=True).attrs[KG_PRICE_IMPLIED_ATTR]
    assert (at["rows"], at["refused_above_cart_max"]) == (6, 0)
    monkeypatch.setattr(T, "PRICE_IMPLIED_CART_MAX_KG", float(np.nextafter(x, 0.0)))
    below = harvest_kg_factors(df, price_implied=True).attrs[KG_PRICE_IMPLIED_ATTR]
    assert (below["rows"], below["refused_above_cart_max"]) == (0, 6)


# ---------------------------------------------------------------------------
# The keyword reaches yield_kg
# ---------------------------------------------------------------------------

def test_yield_kg_passes_it_through_and_carries_the_record():
    df = _frame(_market() + _harvests())
    plots = pd.DataFrame({"Area": [2.0]}, index=pd.MultiIndex.from_tuples(
        [("2017-18", "h0", "1_1")], names=["t", "i", "plot_id"]))
    off = yield_kg(df, plots, on="plot")
    on = yield_kg(df, plots, on="plot", price_implied=True)
    assert KG_PRICE_IMPLIED_ATTR not in off.attrs
    assert on.attrs[KG_PRICE_IMPLIED_ATTR]["rows"] == 6
    got = on.xs("h0", level="i")["Yield_kg"].item()
    assert got == pytest.approx(10.0 * 2.5 / 2.0, rel=0.02)
