"""GH #2138: show the crop kg candidate the screen REFUSES, and why.

Ruling @ligon 2026-12-21, (b): ``harvest_kg_factors`` exposes the refused
candidate weight and the rule that refused it, per row and as an ``attrs``
count.  Nothing served moves: ``KG_FACTOR_MAX`` stays 250 kg (#1559 Q5, "Keep
250 kg for now"), and Malawi's 682 kg Maize / unshelled / Central Ox-Cart
factor stays refused.

The synthetic table below is Malawi's IHS5 shape (``crop_variety`` x ``u`` x
``condition`` x ``region``, a ``Source`` per row): an ox-cart above the
ceiling beside a bag below it.  What the real files give is pinned at the
bottom, cache-gated.
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    KG_FACTOR_MAX,
    KG_FACTOR_REFUSAL_REASONS,
    KG_FACTOR_REFUSED_ATTR,
    _screen_reported_factors,
    _shipped_factor_lookup,
    harvest_kg,
    harvest_kg_factors,
)

INDEX = ["t", "i", "plot_id", "crop", "u", "condition"]
REFUSED_COLUMNS = ["kg_reported_refused", "kg_reported_refused_reason",
                   "kg_shipped_refused", "kg_shipped_refused_reason",
                   "kg_shipped_refused_source"]


def _cp(rows, *, kgfactor=False):
    cols = INDEX + ["crop_variety", "region", "Quantity", "Unit_sold"]
    if kgfactor:
        cols = cols + ["KgFactor"]
    df = pd.DataFrame(rows, columns=cols).set_index(INDEX)
    df["Quantity"] = df["Quantity"].astype("float64")
    if kgfactor:
        df["KgFactor"] = df["KgFactor"].astype("float64")
    return df


def _table():
    """Malawi-shaped: the 682 kg cart is refused, the 50 kg bag is not."""
    rows = [
        ("MAIZE LOCAL", "Ox-Cart", "unshelled", "Central", 682.0, "IHS5 2019"),
        ("MAIZE LOCAL", "Ox-Cart", "shelled", "Central", 388.4, "IHS5 2016"),
        ("MAIZE LOCAL", "50 kg Bag", "unshelled", "Central", 44.0, "IHS5 2019"),
        ("MAIZE LOCAL", "Ox-Cart", "unshelled", "North", 120.0, "IHS5 2019"),
    ]
    t = pd.DataFrame(rows, columns=["crop_variety", "u", "condition", "region",
                                    "KgFactor", "Source"])
    return t.set_index(["crop_variety", "u", "condition", "region"])


def _rows():
    """(t, i, plot_id, crop, u, condition, crop_variety, region, Quantity, Unit_sold)."""
    w = "2019-20"
    return [
        # exact Ox-Cart match above the ceiling: refused, shown
        (w, "h1", "p1", "Maize", "Ox-Cart", "unshelled", "MAIZE LOCAL", "Central", 2.0, None),
        (w, "h2", "p1", "Maize", "Ox-Cart", "shelled", "MAIZE LOCAL", "Central", 1.0, "Ox-Cart"),
        # same crop, another unit: served, nothing refused
        (w, "h3", "p1", "Maize", "50 kg Bag", "unshelled", "MAIZE LOCAL", "Central", 3.0, None),
        # harvested in bags, SOLD by the cart: the sale unit never joins the table
        (w, "h4", "p1", "Maize", "50 kg Bag", "unshelled", "MAIZE LOCAL", "Central", 3.0, "Ox-Cart"),
        # an Ox-Cart below the ceiling: served
        (w, "h5", "p1", "Maize", "Ox-Cart", "unshelled", "MAIZE LOCAL", "North", 1.0, None),
        # missing keys: no region, an unlisted condition, no unit -- no candidate
        (w, "h6", "p1", "Maize", "Ox-Cart", "unshelled", "MAIZE LOCAL", None, 1.0, None),
        (w, "h7", "p1", "Maize", "Ox-Cart", "unknown_condition", "MAIZE LOCAL", "Central", 1.0, None),
        (w, "h8", "p1", "Maize", "Unknown", "unshelled", "MAIZE LOCAL", "Central", 1.0, None),
    ]


def _factors(df, **kw):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return harvest_kg_factors(df, **kw)


def _by_i(frame, col):
    return dict(zip(frame.index.get_level_values("i"), frame[col]))


# ---------------------------------------------------------------------------
# Shipped candidates: the Ox-Cart case
# ---------------------------------------------------------------------------

def test_the_exact_ox_cart_match_shows_its_refused_weight_reason_and_source():
    f = _factors(_cp(_rows()), shipped_factors=_table())
    refused = _by_i(f, "kg_shipped_refused")
    assert refused["h1"] == 682.0 and refused["h2"] == 388.4
    reason = _by_i(f, "kg_shipped_refused_reason")
    assert reason["h1"] == reason["h2"] == "above_max"
    source = _by_i(f, "kg_shipped_refused_source")
    assert (source["h1"], source["h2"]) == ("IHS5 2019", "IHS5 2016")
    # still refused: nothing served from it, and the existing columns unchanged
    row = f.xs("h1", level="i")
    assert row["kg_shipped_rejected"].item()
    assert pd.isna(row["kg_shipped"].item())
    assert pd.isna(row["kg_shipped_source"].item())
    assert row["KgFactorSource"].item() == "none"


def test_other_units_sale_units_and_missing_keys_inherit_nothing():
    f = _factors(_cp(_rows()), shipped_factors=_table())
    refused = _by_i(f, "kg_shipped_refused")
    reason = _by_i(f, "kg_shipped_refused_reason")
    for i in ("h3", "h4", "h5", "h6", "h7", "h8"):
        assert np.isnan(refused[i]), i
        assert pd.isna(reason[i]), i
    served = _by_i(f, "kg_per_unit")
    assert served["h3"] == served["h4"] == 44.0      # the bag, sold by cart or not
    assert served["h5"] == 120.0                      # a cart under the ceiling
    # the flag and the reason say the same thing on every row
    assert (f["kg_shipped_refused_reason"].notna()
            == f["kg_shipped_rejected"]).all()
    assert (f["kg_shipped_refused"].notna() == f["kg_shipped_rejected"]).all()


def test_served_kilograms_do_not_move():
    """A refused candidate serves no row: harvest_kg equals the frame's without it."""
    df = _cp(_rows())
    table = _table()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        got = harvest_kg(df, shipped_factors=table)
        # drop the refused rows from the table: what is left is what serves
        keep = table["KgFactor"] <= KG_FACTOR_MAX
        want = harvest_kg(df, shipped_factors=table[keep])
    pd.testing.assert_frame_equal(got, want)
    f = _factors(df, shipped_factors=table)
    g = _factors(df, shipped_factors=table[keep])
    old = [c for c in f.columns if c not in REFUSED_COLUMNS
           and c not in ("kg_shipped_rejected",)]
    pd.testing.assert_frame_equal(f[old], g[old])


def test_the_attrs_count():
    f = _factors(_cp(_rows()), shipped_factors=_table())
    rec = f.attrs[KG_FACTOR_REFUSED_ATTR]
    counts = f.attrs["kg_factor_sources"]
    assert rec["max"] == KG_FACTOR_MAX
    assert rec["shipped"] == {
        "rows": 2, "rows_with_quantity": 2,
        "by_reason": {"kg_unit_not_one": 0, "year_like": 0, "above_max": 2,
                      "off_label": 0},
        "by_wave": {"2019-20": 2}}
    assert rec["shipped"]["rows"] == counts["shipped_implausible"]
    assert rec["reported"]["rows"] == counts["reported_implausible"] == 0
    assert set(rec["reported"]["by_reason"]) == set(KG_FACTOR_REFUSAL_REASONS)


def test_no_table_no_column_means_empty_refusals():
    rows = [r for r in _rows()]
    f = _factors(_cp(rows))
    for c in REFUSED_COLUMNS:
        assert f[c].isna().all(), c
    rec = f.attrs[KG_FACTOR_REFUSED_ATTR]
    assert rec["reported"]["rows"] == rec["shipped"]["rows"] == 0


# ---------------------------------------------------------------------------
# Reported candidates: the three rules
# ---------------------------------------------------------------------------

def _reported_rows():
    w = "2017-18"
    base = dict(crop_variety=None, region=None, Unit_sold=None)
    out = []
    for i, (u, q, k) in enumerate([
            ("Kg", 10.0, 5.0),          # a kilogram that is not 1
            ("Sac", 2.0, 2018.0),       # a year in the factor field
            ("Autre", 3.0, 1000.0),     # a tonne-like Autre (Mali, Burkina)
            ("Charretee", 1.0, 300.0),  # a cart (Mali 2017-18)
            ("Kg", 1.0, 2018.0),        # both: the kilogram rule names it
            ("Sac", 2.0, 100.0),        # passes
            ("Sac", 0.0, 400.0),        # refused, no harvest quantity
    ]):
        out.append((w, f"r{i}", "p1", "Mil", u, "unknown_condition",
                    base["crop_variety"], base["region"], q, base["Unit_sold"], k))
    return out


def test_each_rule_names_its_refusals():
    f = _factors(_cp(_reported_rows(), kgfactor=True))
    reason = {i: (None if pd.isna(r) else r)
              for i, r in _by_i(f, "kg_reported_refused_reason").items()}
    refused = _by_i(f, "kg_reported_refused")
    assert reason == {
        "r0": "kg_unit_not_one", "r1": "year_like", "r2": "above_max",
        "r3": "above_max", "r4": "kg_unit_not_one", "r5": None, "r6": "above_max"}
    assert refused["r2"] == 1000.0 and refused["r3"] == 300.0
    assert np.isnan(refused["r5"])
    rec = f.attrs[KG_FACTOR_REFUSED_ATTR]["reported"]
    assert rec["rows"] == 6 and rec["rows_with_quantity"] == 5
    assert rec["by_reason"] == {"kg_unit_not_one": 2, "year_like": 1, "above_max": 3,
                                "off_label": 0}
    assert rec["rows"] == f.attrs["kg_factor_sources"]["reported_implausible"]
    # the refused value is never served: the Sac row's own 100 serves, the rest fall
    src = _by_i(f, "KgFactorSource")
    assert src["r5"] == "reported"
    assert all(src[i] != "reported" for i in ("r0", "r1", "r2", "r3", "r4", "r6"))


@pytest.mark.parametrize("seed", range(5))
def test_the_reasons_partition_exactly_what_the_screen_refuses(seed):
    """One set of rules: refused <=> rejected, on arbitrary factors and units."""
    rng = np.random.default_rng(seed)
    n = 400
    units = rng.choice(["Kg", "kg", "Sac", "Ox-Cart", "Unknown", "Gramme"], n)
    vals = rng.choice([np.nan, -1.0, 0.0, 0.5, 1.0, 1.005, 2.0, 120.0, 250.0,
                       250.5, 1999.0, 2018.0, 2018.5, 1e6], n)
    df = pd.DataFrame({"u": units, "KgFactor": vals})
    from lsms_library.transformations import _refused_factors
    screened, rejected = _screen_reported_factors(df, df["KgFactor"])
    refused, reason = _refused_factors(df, df["KgFactor"])
    assert (pd.notna(reason) == rejected).all()
    assert (np.isfinite(refused) == rejected).all()
    assert np.array_equal(refused[rejected], df["KgFactor"].to_numpy()[rejected])
    assert set(reason[rejected]) <= set(KG_FACTOR_REFUSAL_REASONS)


def test_shipped_lookup_returns_three_values():
    """The docstring names three returns; the caller uses the third (GH #2138)."""
    df = _cp(_rows())
    values, source, matched = _shipped_factor_lookup(df, _table())
    assert matched == int(np.isfinite(values).sum())
    assert "matched" in (_shipped_factor_lookup.__doc__ or "")


# ---------------------------------------------------------------------------
# Real data, cache-gated: Malawi IHS5 2019-20 (the issue's reproduction)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def malawi_2019():
    from lsms_library.country import Country
    from lsms_library.paths import countries_root
    path = countries_root() / "Malawi" / "_" / "malawi.py"
    if not path.exists():                                     # pragma: no cover
        pytest.skip("malawi.py not present")
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("malawi_gh2138", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = Country("Malawi")
            cp = c.crop_production(waves=["2019-20"])
            cp = mod.with_region(cp, c.cluster_features(waves=["2019-20"]))
            table = mod.crop_conversion_factors(waves=["2019-20"], by_variety=True)
    except Exception as exc:                                  # pragma: no cover
        pytest.skip(f"Malawi 2019-20 unavailable: {type(exc).__name__}: {exc}")
    finally:
        sys.path.remove(str(path.parent))
    return cp, table


@pytest.mark.requires_s3    # decided before the fixture builds a whole wave (GH #2467)
def test_malawi_2019_ox_cart_refusals_reproduce_the_issue(malawi_2019):
    cp, table = malawi_2019
    f = _factors(cp, shipped_factors=table)
    qty = pd.to_numeric(cp["Quantity"], errors="coerce").to_numpy()
    refused = f["kg_shipped_refused"].to_numpy()
    farm = np.asarray(cp.index.get_level_values("plot_id") == "Farm-level",
                      dtype=bool)
    harvest = np.isfinite(refused) & (qty > 0) & ~farm
    units = set(cp.index.get_level_values("u")[harvest])
    assert units == {"Ox-Cart"}, units
    assert (f["kg_shipped_refused_reason"][harvest] == "above_max").all()
    crop = np.asarray(cp.index.get_level_values("crop").astype(str))
    cond = np.asarray(cp.index.get_level_values("condition").astype(str))
    # the issue's 714 / 648 / 609 / 509 (AgWelfare panel, abfa47f9b)
    assert int(harvest.sum()) == 714
    assert int((harvest & (crop == "Maize")).sum()) == 648
    assert int((harvest & (crop == "Maize") & (cond == "unshelled")).sum()) == 609
    assert int((harvest & (refused == 682.0)).sum()) == 509
    # and served exactly as before: no refused row reaches the shipped layer
    assert not (f["KgFactorSource"].to_numpy()[harvest] == "shipped").any()


# ---------------------------------------------------------------------------
# Q2138-1 (ruling 2026-12-21): the refused SOLD-side factor, per row
# ---------------------------------------------------------------------------

def _sold(units, harvest, factors, quantities=None):
    n = len(units)
    df = pd.DataFrame({
        "t": ["2019-20"] * n, "i": [f"h{k}" for k in range(n)], "j": ["Maize"] * n,
        "u": harvest,
        "Unit_sold": pd.array(units, dtype="string"),
        "Quantity_sold": pd.array(quantities or [2.0] * n, dtype="Float64"),
        "Value_sold": pd.array([200.0] * n, dtype="Float64"),
        "Quantity": pd.array([10.0] * n, dtype="Float64"),
        "KgFactor_sold": factors,
    })
    return df.set_index(["t", "i", "j", "u"])


def test_a_refused_sold_factor_is_shown_per_row():
    from lsms_library.transformations import (KG_SOLD_FACTOR_SOURCES,
                                              KG_SOLD_REFUSED_ATTR,
                                              median_price_valuation,
                                              sold_kg_factors)
    df = _sold(["Basket", "Kg", "Basket", "Basket", None, "Sack (100 kgs)", "Basket"],
               ["Kg", "Kg", "Kg", "Kg", "Sack (100 kgs)", "Kg", "Kg"],
               [400.0, 3.0, 2018.0, 50.0, np.nan, np.nan, np.nan])
    f = sold_kg_factors(df)
    assert f.index.equals(df.index)
    by = dict(zip(df.index.get_level_values("i"), f.itertuples(index=False)))
    assert (by["h0"].kg_sold_refused, by["h0"].kg_sold_refused_reason) == (400.0, "above_max")
    assert (by["h1"].kg_sold_refused, by["h1"].kg_sold_refused_reason) == (3.0, "kg_unit_not_one")
    assert (by["h2"].kg_sold_refused, by["h2"].kg_sold_refused_reason) == (2018.0, "year_like")
    assert np.isnan(by["h3"].kg_sold_refused) and pd.isna(by["h3"].kg_sold_refused_reason)
    assert by["h3"].kg_sold_supplied == 50.0 and by["h3"].kg_per_sold_unit == 50.0
    src = dict(zip(df.index.get_level_values("i"), f["KgFactorSoldSource"]))
    assert src == {"h0": "none", "h1": "sold_unit", "h2": "none", "h3": "supplied",
                   "h4": "harvest_fallback", "h5": "sold_unit", "h6": "none"}
    assert set(src.values()) <= set(KG_SOLD_FACTOR_SOURCES)
    # one resolver: the valuation's own count, and its own factor
    out = median_price_valuation(df, [], threshold=1)
    c = out.attrs["sold_quantity_conversion"]
    assert f.attrs["sold_quantity_conversion"] == c
    counts = f["KgFactorSoldSource"].value_counts().to_dict()
    assert (counts.get("supplied", 0), counts.get("sold_unit", 0),
            counts.get("harvest_fallback", 0), counts.get("none", 0)) == (
        c["supplied_factor"], c["sold_unit"], c["harvest_fallback"], c["unresolved"])
    rec = f.attrs[KG_SOLD_REFUSED_ATTR]
    assert rec["rows"] == c["supplied_factor_rejected"] == 3
    assert rec["by_reason"] == {"kg_unit_not_one": 1, "year_like": 1, "above_max": 1,
                                "off_label": 0}
    assert rec["rows_with_quantity"] == 3 and rec["max"] == KG_FACTOR_MAX
    # shown, never served: the valuation's frame is the two columns it was
    assert list(out.columns) == ["_unit_price", "Value"]


def test_without_a_sold_factor_column_nothing_is_refused():
    from lsms_library.transformations import KG_SOLD_REFUSED_ATTR, sold_kg_factors
    df = _sold(["Kg", None], ["Kg", "Kg"], [np.nan, np.nan]).drop(columns="KgFactor_sold")
    f = sold_kg_factors(df)
    assert f["kg_sold_refused"].isna().all() and f["kg_sold_refused_reason"].isna().all()
    assert f.attrs[KG_SOLD_REFUSED_ATTR]["rows"] == 0
    assert list(f["KgFactorSoldSource"]) == ["sold_unit", "harvest_fallback"]
