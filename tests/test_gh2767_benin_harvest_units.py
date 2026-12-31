"""GH #2767: Benin harvests whose number is kilograms and whose unit says otherwise.

Ruling (@ligon, 2026-12-31): the recorded Quantity and unit stay; the number is read as
kilograms where the household's own sale price supports it and rules out the recorded unit;
a harvest over 100 tonnes AND 50 tonnes per hectare that is not corrected has no kilograms.
Second ruling, same day: a sale in Kg of the same crop is evidence too, and a sale in sacks
priced like kilograms is flagged with its values unchanged.
"""
import functools
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import transformations as T
from lsms_library.derivations import MULTI_SEP
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

KG = "Benin::crop_production::number-read-as-kg"
HARVEST = "Benin::crop_production::impossible-harvest-kg-withheld"
SALE = "Benin::crop_production::impossible-sale-kg-withheld"
KG_SALE = "Benin::crop_production::number-read-as-kg-from-kg-sale"
SUSPECT = "Benin::crop_production::sale-priced-like-kilograms"
SACK = "Sac (100 Kg)"


@functools.lru_cache(maxsize=1)
def _benin():
    path = countries_root() / "Benin" / "_" / "benin.py"
    spec = importlib.util.spec_from_file_location("benin_for_gh2767", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _has(frame, key):
    return frame["Derivation"].map(
        lambda v: isinstance(v, str) and key in v.split(MULTI_SEP)).to_numpy(dtype=bool)


def _wave(u="Tonne", q=2000.0, sold=2000.0, value=520_000.0, unit_sold=None, sellers=40,
          area=2.0, plot="1_1", others_price=250.0, derivation=pd.NA):
    """`sellers` ordinary Kg households, and one household `x` to be judged."""
    rows = [dict(i=f"h{n}", plot_id="1_1", crop="Coton", u="Kg", Quantity=2000.0,
                 Quantity_sold=2000.0, Unit_sold="Kg", Value_sold=2000.0 * others_price,
                 Derivation=pd.NA) for n in range(sellers)]
    rows.append(dict(i="x", plot_id=plot, crop="Coton", u=u, Quantity=q, Quantity_sold=sold,
                     Unit_sold=unit_sold or u, Value_sold=value, Derivation=derivation))
    areas = pd.DataFrame({"i": [r["i"] for r in rows], "plot_id": "1_1", "area_max": 2.0})
    areas.loc[areas["i"].eq("x"), "area_max"] = area
    return pd.DataFrame(rows), areas


def _judge(**change):
    df, areas = _wave(**change)
    out = _benin().derive_harvest_units(df, areas)
    recorded = ["i", "plot_id", "crop", "u", "Quantity", "Quantity_sold", "Unit_sold", "Value_sold"]
    pd.testing.assert_frame_equal(out[recorded], df[recorded])     # step 1, on every call
    assert out["Quantity_kg"].iloc[:-1].isna().all() and out["Derivation"].iloc[:-1].isna().all()
    return out.iloc[-1]


# ---- step 2 ---------------------------------------------------------------

@pytest.mark.parametrize("u", ["Tonne", SACK, "Sac (50 Kg)", "Sac (25 Kg)"])
def test_a_number_that_sells_like_kilograms_is_kilograms(u):
    row = _judge(u=u, q=2500.0, sold=2000.0)
    assert (row["Quantity_kg"], row["Quantity_sold_kg"], row["Derivation"]) == (2500, 2000, KG)


@pytest.mark.parametrize("change", [
    dict(sellers=29),                                      # too few other sellers
    dict(value=2000 * 250 * 1.51),                         # price too high for kilograms
    dict(value=2000 * 250 / 1.51),                         # and too low
    dict(u="Sac (10 Kg)", value=2000 * 250 * 1.2),         # the recorded unit not ruled out
    dict(sold=2001.0, value=2001 * 260.0),                 # more sold than harvested
    dict(sold=499.0, value=499 * 260.0),                   # under a quarter of it
    dict(q=14.0, sold=14.0, value=14 * 260.0),             # 14 kg is no cotton harvest
    dict(q=20_001.0, sold=20_001.0, value=20_001 * 260.0),  # nor is over ten times the usual
    dict(value=np.nan),                                    # no price
    dict(value=2000 * 25_000.0),                           # an ordinary sale of sacks
], ids=["support", "high", "low", "recorded-unit", "oversold", "tiny-sale",
        "tiny-harvest", "huge-harvest", "no-price", "ordinary"])
def test_each_condition_is_needed(change):
    change = {"u": SACK, **change}
    row = _judge(area=1000.0, **change)                    # a large area, so step 3 is silent
    assert pd.isna(row["Quantity_kg"]) and pd.isna(row["Quantity_sold_kg"])
    # the harvest is not corrected, but a sale in kilograms' range at their price is flagged
    flagged = change.get("sold") in (2001.0, 499.0)
    assert row["Derivation"] == SUSPECT if flagged else pd.isna(row["Derivation"])


@pytest.mark.parametrize("change", [
    {}, dict(sellers=10), dict(sold=500.0, value=500 * 260.0), dict(plot="Farm-level"),
    dict(area=1000.0), dict(u="Tonne")])
def test_a_kg_sale_shows_an_impossible_sack_harvest_is_kilograms(change):
    row = _judge(**{**dict(u=SACK, unit_sold="Kg"), **change})
    assert (row["Quantity_kg"], row["Derivation"]) == (2000, KG_SALE)
    assert pd.isna(row["Quantity_sold_kg"])                # the sale states its own kilograms


@pytest.mark.parametrize("change", [
    dict(sellers=9),                                       # too few other sellers
    dict(value=2000 * 250 * 1.51),                         # not the price of a kilogram
    dict(value=2000 * 250 / 1.51),
    dict(sold=2001.0, value=2001 * 260.0),                 # more sold than harvested
    dict(sold=499.0, value=499 * 260.0),                   # under a quarter of it
    dict(q=1000.0, sold=1000.0, value=1000 * 260.0),       # 100 t, which sacks can be
    dict(value=np.nan),
    dict(unit_sold="Panier"),                              # no kilograms stated
    dict(u="Unknown"), dict(u="Kg"),
], ids=["support", "high", "low", "oversold", "tiny-sale", "possible", "no-price", "basket",
        "unknown", "kg"])
def test_each_condition_of_the_kg_sale_is_needed(change):
    row = _judge(**{**dict(u=SACK, unit_sold="Kg", area=1000.0), **change})
    assert pd.isna(row["Quantity_kg"]) and pd.isna(row["Derivation"])


def test_a_true_sack_harvest_with_a_kg_sale_is_left_alone():
    """The case price cannot tell apart: 200 sacks, 200 kg of them sold at the going price."""
    row = _judge(u=SACK, q=200.0, sold=200.0, unit_sold="Kg", value=200 * 250.0, area=50.0)
    assert pd.isna(row["Quantity_kg"]) and pd.isna(row["Derivation"])


# ---- a sale in sacks at a kilogram's price --------------------------------

@pytest.mark.parametrize("u, q", [("Kg", 2000.0), ("Unknown", np.nan), (SACK, 20.0)])
def test_a_sale_priced_like_kilograms_is_flagged_and_unchanged(u, q):
    row = _judge(u=u, q=q, unit_sold=SACK, area=1000.0)
    assert row["Derivation"] == SUSPECT
    assert pd.isna(row["Quantity_kg"]) and pd.isna(row["Quantity_sold_kg"])


@pytest.mark.parametrize("change", [
    dict(sellers=29), dict(value=2000 * 250 * 1.51), dict(value=2000 * 250 / 1.51),
    dict(sold=8.0, value=8 * 260.0),                       # 8 sacks: the value is the slip
    dict(sold=20_001.0, value=20_001 * 260.0, area=1e6),
    dict(unit_sold="Sac (5 Kg)"),                          # a cheap small sack, not a slip
    dict(unit_sold="Kg"), dict(value=np.nan),
    dict(value=2000 * 25_000.0),                           # an ordinary sale of sacks
], ids=["support", "high", "low", "tiny", "huge", "small-sack", "kg", "no-price", "ordinary"])
def test_other_sales_are_not_flagged(change):
    row = _judge(**{**dict(u="Kg", unit_sold=SACK, area=1000.0), **change})
    assert pd.isna(row["Derivation"])


def test_a_withheld_sale_is_not_also_flagged():
    assert _judge(u="Kg", unit_sold=SACK, area=2.0)["Derivation"] == SALE


def test_the_reference_leaves_the_own_household_out():
    b = _benin()
    price = pd.Series([10.0, 20.0, 30.0, 999.0, 999.0])
    house = pd.Series(["a", "b", "c", "x", "x"])
    median, support = b._median_of_others(price, house, pd.Series("Coton", index=price.index),
                                          pd.Series([False, False, False, True, False]))
    assert (median[3], support[3]) == (20.0, 3)


# ---- step 3 ---------------------------------------------------------------

@pytest.mark.parametrize("q, area, withheld", [
    (6400.0, 2.0, True),         # both limits
    (6400.0, 200.0, False),      # 32 t/ha
    (90.0, 0.5, False),          # 180 t/ha, 90 t
    (100.0, 1.0, False),         # exactly 100 t
    (200.0, 4.0, False),         # exactly 50 t/ha
    (6400.0, np.nan, False),     # no usable area
])
def test_a_harvest_is_withheld_over_both_limits_only(q, area, withheld):
    row = _judge(q=q, sold=np.nan, value=np.nan, area=area)
    assert (row["Derivation"] == HARVEST if withheld else pd.isna(row["Derivation"]))
    assert pd.isna(row["Quantity_kg"])


def test_a_farm_level_row_is_corrected_but_never_withheld():
    assert pd.isna(_judge(plot="Farm-level", sold=np.nan, value=np.nan)["Derivation"])
    assert _judge(plot="Farm-level")["Derivation"] == KG


def test_a_sale_is_judged_on_its_own_number():
    possible = _judge(q=6400.0, sold=50.0, value=50 * 250_000.0)
    assert possible["Derivation"] == HARVEST
    only_the_sale = _judge(u="Kg", q=7000.0, sold=7000.0, unit_sold=SACK, value=582_000.0)
    assert only_the_sale["Derivation"] == SALE
    both = _judge(q=2050.0, sold=2050.0, value=265_000.0, derivation="Benin::a::b")
    assert both["Derivation"].split(MULTI_SEP) == sorted(["Benin::a::b", HARVEST, SALE])


def test_the_larger_usable_area_is_the_one_that_counts():
    s16a = pd.DataFrame({
        "grappe": 1, "menage": 2, "s16aq02": 1, "s16aq03": range(1, 7),
        "s16aq45": [1, 1, 2, 1, 1, 1], "s16aq47": [0.5, 19_854.0, 3.0, 12.0, np.nan, 0.0],
        "s16aq09a": [2.0, 2.0, 1.0, 3.0, 5000.0, np.nan], "s16aq09b": [1, 1, 1, 1, 2, 1]})
    got = _benin().plot_area_readings(s16a)
    assert got["area_max"].tolist()[:5] == [2.0, 2.0, 1.0, 12.0, 0.5]
    assert np.isnan(got["area_max"].iloc[5])
    assert got["i"].eq("1002").all() and got["plot_id"].tolist() == [f"1_{n}" for n in range(1, 7)]


# ---- the kilogram ladder --------------------------------------------------

def _served(keys, country=False):
    df, _ = _wave()
    df = pd.concat([df.iloc[:40], df.iloc[[-1]].assign(i=[f"x{n}" for n in range(1)])])
    df = pd.concat([df] + [df.iloc[[-1]].assign(i=f"y{n}", Derivation=k) for n, k in enumerate(keys)])
    df = df.assign(t="2021-22", condition="unknown_condition",
                   Quantity_kg=np.where([k == KG for k in df["Derivation"].fillna("")], df["Quantity"], np.nan))
    levels = ["t", "i", "plot_id", "crop", "u", "condition"]
    if country:
        df, levels = df.assign(country="Benin"), ["country"] + levels
    return df.set_index(levels)


@pytest.mark.parametrize("country", [False, True])
def test_a_withheld_harvest_gets_no_kilograms_from_any_layer(country):
    df = _served([HARVEST, "Benin::a::b+" + HARVEST, HARVEST + "-not", KG], country)
    for more in ({}, {"price_implied": True}, {"unit_kg": {"Tonne": 1000.0}}):
        f = T.harvest_kg_factors(df, **more)
        assert f["KgFactorSource"].iloc[-5:].tolist() == ["metric", "none", "none", "metric", "survey_kg"]
        assert f["kg_per_unit"].iloc[-4:-2].isna().all()
    withheld = f.attrs["kg_factor_withheld"]
    assert withheld["rows"] == 2
    assert withheld["by_wave"] == ({"Benin": {"2021-22": 2}} if country else {"2021-22": 2})
    kg = T.harvest_kg(df)
    assert kg.attrs["kg_factor_withheld"] == withheld
    by_house = kg["Harvest_kg"].droplevel([n for n in kg.index.names if n != "i"])
    assert "y0" not in by_house and "y1" not in by_house
    assert (by_house["x0"], by_house["y2"], by_house["y3"]) == (2_000_000, 2_000_000, 2000)
    # carry_native is the documented over-count: it adds the native number, as for any blank.
    native = T.harvest_kg(df, carry_native=True)["Harvest_kg"]
    assert native.xs("y0", level="i").tolist() == [2000]


def test_the_price_rung_does_not_serve_a_withheld_harvest():
    """In a unit stating no mass, where other sales do give that opt-in rung a weight."""
    rows = [dict(i=f"{u}{n}", u=u, Quantity=2.0, Quantity_sold=2.0, Unit_sold=u,
                 Value_sold=2 * price, Derivation=pd.NA)
            for u, price in (("Kg", 250.0), ("Bassine", 5000.0)) for n in range(8)]
    rows[-1]["Derivation"] = HARVEST
    df = pd.DataFrame(rows).assign(t="2021-22", plot_id="1_1", crop="Coton",
                                   condition="unknown_condition")
    df = df.set_index(["t", "i", "plot_id", "crop", "u", "condition"])
    f = T.harvest_kg_factors(df, price_implied=True)
    assert f["KgFactorSource"].iloc[-2:].tolist() == ["price_implied", "none"]
    assert np.isnan(f["kg_per_unit"].iloc[-1])


def test_a_withheld_harvest_is_absent_from_yield():
    df = _served([HARVEST])
    plots = pd.DataFrame({"Area": 2.0}, index=pd.MultiIndex.from_frame(
        df.reset_index()[["t", "i", "plot_id"]].drop_duplicates()))
    got = T.yield_kg(df, plots, on="plot")
    assert got.attrs["kg_factor_withheld"]["rows"] == 1
    houses = got.index.get_level_values("i")
    assert "y0" not in houses and "x0" in houses


def test_the_sale_side_reads_its_own_keys():
    df = _served([SALE, KG, HARVEST])
    f = T.sold_kg_factors(df)
    assert f["KgFactorSoldSource"].iloc[-4:].tolist() == ["sold_unit", "none", "supplied", "sold_unit"]
    assert f["kg_per_sold_unit"].iloc[-2] == 1.0 and np.isnan(f["kg_per_sold_unit"].iloc[-3])
    counts = f.attrs["sold_quantity_conversion"]
    assert counts["withheld"] == 1
    assert sum(counts[k] for k in ("supplied_factor", "sold_unit", "harvest_fallback",
                                   "unresolved")) == len(df)
    # so the slipped sales price nothing at 0.26 a kilogram
    keyed = df.iloc[[-3, -2]]
    price = T.median_price_valuation(keyed.assign(kg=1.0), geo_levels=[], item_keys=("crop",),
                                     quantity_col="kg", threshold=1)["_unit_price"]
    assert price.tolist() == [260.0, 260.0]


def test_the_two_new_keys_on_the_ladder():
    """The corrected harvest is the survey's number; the flag changes no kilogram."""
    df = _served([KG_SALE, SUSPECT])
    df.loc[[k == KG_SALE for k in df["Derivation"].fillna("")], "Quantity_kg"] = 2000.0
    f, s = T.harvest_kg_factors(df), T.sold_kg_factors(df)
    assert f["KgFactorSource"].iloc[-2:].tolist() == ["survey_kg", "metric"]
    assert f["kg_per_unit"].iloc[-2] == 1.0
    # KG_SALE begins with KG, whose sold number is kilograms: a prefix match would give 1
    assert s["kg_per_sold_unit"].iloc[-3:].tolist() == [1000, 1000, 1000]


def test_without_a_key_nothing_changes():
    df = _served(["Benin::a::b"])
    for frame in (df, df.drop(columns="Derivation")):
        f, s = T.harvest_kg_factors(frame), T.sold_kg_factors(frame)
        assert f["kg_per_unit"].iloc[-1] == s["kg_per_sold_unit"].iloc[-1] == 1000
        assert "kg_factor_withheld" not in f.attrs
        assert "withheld" not in s.attrs["sold_quantity_conversion"]


def test_the_keys_the_ladder_reads_are_registered():
    registered = set(ll.Country("Benin").derivations("crop_production"))
    assert {KG, HARVEST, SALE, KG_SALE, SUSPECT} <= registered
    assert T.KG_WITHHELD_KEYS == {HARVEST}
    assert T.SOLD_KG_WITHHELD_KEYS == {SALE} and T.SOLD_NUMBER_IS_KG_KEYS == {KG}


# ---- the survey -----------------------------------------------------------

CORRECTED = {
    "2018-19": {("58047", "2_2"), ("79065", "1_3"), ("81043", "1_1"), ("83061", "1_4"),
                ("83086", "1_1"), ("83099", "1_1")},
    "2021-22": {("63038", "1_2"), ("75037", "1_2"), ("75064", "1_1"), ("77058", "1_1"),
                ("347096", "1_1"), ("375011", "1_2"), ("376077", "1_2")}}
WITHHELD = {
    "2018-19": {("54068", "1_1"), ("60035", "2_2"), ("79003", "1_2"),
                ("79055", "1_3"), ("85040", "1_1"), ("178031", "1_1"), ("220029", "1_1"),
                ("220047", "1_1"), ("220047", "1_4"), ("220065", "1_2"), ("221029", "1_3"),
                ("221051", "1_7")},
    "2021-22": {("E2_63062", "2_1"), ("66137", "1_3"), ("66153", "1_1"), ("186092", "1_1"),
                ("376064", "1_1")}}
CORRECTED_BY_KG_SALE = {"2018-19": {("223028", "1_1"), ("58057", "1_1")}, "2021-22": set()}
FLAGGED_SALES = {          # the first two, and the first three, are those the ruling names
    "2018-19": {("178014", "1_1"), ("385017", "1_3"), ("221015", "1_2"), ("222039", "1_1")},
    "2021-22": {("376050", "1_2"), ("77058", "1_2"), ("29017", "1_1"), ("132004", "1_1"),
                ("376064", "1_1")}}
WITHHELD_SALES = {
    "2018-19": {("40096", "1_1"), ("52095", "1_1"), ("54068", "1_1"), ("60035", "2_2"),
                ("79003", "1_2"), ("79055", "1_3"), ("85040", "1_1"), ("220047", "1_4"),
                ("220065", "1_2")},
    "2021-22": {("E2_63062", "2_1"), ("66137", "1_3"), ("186092", "1_1")}}


@functools.lru_cache(maxsize=1)
def _crops():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Benin").crop_production()


def _where(frame, mask, wave):
    ids = frame[mask].index.to_frame()
    ids = ids[ids["t"].eq(wave)]
    return set(zip(ids["i"].astype(str), ids["plot_id"].astype(str)))


@pytest.mark.requires_s3
class TestDelivered:
    @pytest.mark.parametrize("wave", ["2018-19", "2021-22"])
    def test_which_rows(self, wave):
        c = _crops()
        assert _where(c, _has(c, KG), wave) == CORRECTED[wave]
        assert _where(c, _has(c, HARVEST), wave) == WITHHELD[wave]
        assert _where(c, _has(c, SALE), wave) == WITHHELD_SALES[wave]
        assert _where(c, _has(c, KG_SALE), wave) == CORRECTED_BY_KG_SALE[wave]
        assert _where(c, _has(c, SUSPECT), wave) == FLAGGED_SALES[wave]
        read = CORRECTED[wave] | CORRECTED_BY_KG_SALE[wave]
        assert _where(c, c["Quantity_kg"].notna(), wave) == read
        assert _where(c, c["Quantity_sold_kg"].notna(), wave) == CORRECTED[wave]
        assert not ((_has(c, KG) | _has(c, KG_SALE)) & (_has(c, HARVEST) | _has(c, SALE))).any()
        assert not (_has(c, SUSPECT) & (_has(c, KG) | _has(c, SALE))).any()
        assert not (c.index.get_level_values("plot_id") == "Farm-level")[
            _has(c, KG) | _has(c, HARVEST) | _has(c, SALE)].any()

    def test_the_flag_changes_no_kilogram(self):
        c = _crops()
        flag = _has(c, SUSPECT)
        bare = c.assign(Derivation=pd.NA)
        for kg in (lambda d: T.sold_kg_factors(d)["kg_per_sold_unit"],):
            np.testing.assert_array_equal(kg(c)[flag], kg(bare)[flag])
        sold = (c["Quantity_sold"].astype(float) * T.sold_kg_factors(c)["kg_per_sold_unit"])[flag]
        assert sorted(sold) == [10_000, 25_000, 30_000, 40_000, 60_000, 70_800, 80_000,
                                200_000, 210_000]
        assert c.attrs["derivations"]["Benin"][SUSPECT]["rows"] == 9

    def test_the_recorded_harvest_and_unit_stay(self):
        """Step 1, against the 2018-19 file: every number, and the unit on the keyed rows."""
        raw = get_dataframe(countries_root() / "Benin/2018-19/Data/s16c_me_ben2018.dta",
                            convert_categoricals=True)
        raw = raw[raw["s16cq04"].notna()]
        c = _crops().xs("2018-19", level="t")
        for served, var in (("Quantity", "s16cq12a"), ("Quantity_sold", "s16cq16a"),
                            ("Value_sold", "s16cq17")):
            assert (np.sort(c[served].dropna().astype(float))
                    == np.sort(raw[var].dropna().astype(float))).all()
        assert set(c[_has(c, KG)].index.get_level_values("u")) == {SACK}
        late = _crops().xs("2021-22", level="t")
        assert set(late[_has(late, HARVEST)].index.get_level_values("u")) == {"Tonne", SACK}
        assert late[_has(late, HARVEST)]["Quantity"].max() == 20_000

    @pytest.mark.parametrize("wave, rows, total", [("2018-19", 6008, 11_433_506.82),
                                                   ("2021-22", 4405, 10_379_259.15)])
    def test_totals(self, wave, rows, total):
        c = _crops()
        c = c[c.index.get_level_values("t") == wave]
        kg = T.harvest_kg(c)["Harvest_kg"]
        assert len(kg) == rows and kg.sum() == pytest.approx(total)
        assert kg.max() <= 175_000

    def test_the_kilograms_a_unit_states_are_the_ladders(self):
        """benin.stated_kg judges a harvest by the mass harvest_kg would serve it."""
        c = _crops()
        f = T.harvest_kg_factors(c.drop(columns=["Derivation", "Quantity_kg"]))
        units = pd.Series(c.index.get_level_values("u"))
        pd.testing.assert_series_equal(
            _benin().stated_kg(units), pd.Series(f["kg_metric"].to_numpy()), check_names=False)

    @pytest.mark.parametrize("key, wave", [(k, w) for k in (KG, HARVEST, SALE, KG_SALE, SUSPECT)
                                           for w in ("2018-19", "2021-22")])
    def test_the_inputs_join_to_the_keyed_rows(self, key, wave):
        c = _crops()
        raw = ll.Country("Benin").derivation_inputs(key, wave=wave)
        assert _where(raw, slice(None), wave) == _where(c, _has(c, key), wave)
        assert raw.index.is_unique
        if key == KG:
            assert (raw["other_sellers"] >= 30).all()
            assert (raw["price"] / raw["reference_price"]).between(1 / 1.5, 1.5).all()

    def test_the_surveys_own_kilograms_agree(self):
        """s16dq05c is the survey's kilograms of a sale; the rule does not read it."""
        raw = ll.Country("Benin").derivation_inputs(KG, wave="2021-22")
        sacks = raw[raw["s16dq05b"].astype(str).eq(SACK)]
        assert len(sacks) == 6
        assert (sacks["s16dq05c"].astype(float) == sacks["s16dq05a"].astype(float)).all()

    def test_a_wave_alone_and_feature_give_the_same(self):
        c = _crops()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pooled = ll.Feature("crop_production")(["Benin"])
        assert _has(pooled, HARVEST).sum() == 17 and _has(pooled, KG).sum() == 13
        assert T.harvest_kg(pooled)["Harvest_kg"].sum() == pytest.approx(
            T.harvest_kg(c)["Harvest_kg"].sum())
        for wave in ("2018-19", "2021-22"):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                alone = ll.Country("Benin").crop_production(waves=[wave])
            pd.testing.assert_frame_equal(alone, c[c.index.get_level_values("t") == wave],
                                          check_index_type=False)
