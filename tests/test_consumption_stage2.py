"""GH #2212 stage 2: the aggregates of the five LSMS-ISA countries, on the data.

For each wave: the exact identities its conventions rest on, that every value
the file releases is served on the right household and unchanged, that every
household joins to ``sample()``, and what ``harmonised=True`` serves.
"""
from __future__ import annotations

import ast
import warnings
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import consumption
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

pytestmark = pytest.mark.requires_s3

#: float32 storage: the worst identity in the files is off by about 3e-7.
RTOL = 1e-6


def _raw(path):
    return get_dataframe(str(Path(countries_root()) / path), convert_categoricals=False,
                         missing_codes=False)


def _spec(country, folder, name="_CONSUMPTION"):
    for p in (Path(countries_root()) / country / folder / "_").glob("*.py"):
        for node in ast.parse(p.read_text()).body:
            if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == name:
                return ast.literal_eval(node.value)
    raise KeyError((country, folder))


@lru_cache(maxsize=None)
def _sample(country):
    return ll.Country(country).sample()


def _same(a, b):
    np.testing.assert_allclose(np.asarray(a, float), np.asarray(b, float), rtol=RTOL)


@pytest.fixture(scope="module")
def served():
    cache = {}

    def get(country, harmonised=False):
        key = (country, harmonised)
        if key not in cache:
            cache[key] = ll.Country(country).consumption(harmonised=harmonised)
        return cache[key]
    return get


def _check_served(country, frame, t, raw, key, spec, *, prefix="", walk=None):
    """Every released value is on its own household, and nothing else is served."""
    got = frame.xs(t, level="t")
    ids = raw[key].map(format_id).map(lambda x: prefix + x)
    if walk:
        ids = ids.map(lambda x: walk.get(x, x))
    size = spec.get("household_size")
    variable = got.index.get_level_values("Variable")
    assert set(variable) == set(spec["series"])
    for var, conv in spec["series"].items():
        rows = got[variable == var]
        want = pd.Series(raw[var].to_numpy(float), index=ids.to_numpy()).dropna()
        assert want.index.is_unique and len(rows) == len(want), (t, var)
        have = rows.reset_index().set_index("i")
        _same(have["Consumption"].reindex(want.index), want)
        assert set(have["Component"]) == {conv[0]} and set(have["Basis"]) == {conv[1]}
        for col, value in zip(("Period", "Prices", "PriceBase"), conv[2:]):
            assert set(have[col].dropna()) == ({value} if value else set()), (t, var, col)
            assert have[col].isna().all() == (value is None), (t, var, col)
        if size:
            _same(have["HouseholdSize"].reindex(want.index),
                  pd.Series(raw[size].to_numpy(float), index=ids.to_numpy()).reindex(want.index))
        else:
            assert have["HouseholdSize"].isna().all()
    # Every household joins to `sample()`, and takes its cluster from there.
    clusters = _sample(country).xs(t, level="t")["v"]
    households = got.reset_index()[["i", "v"]].drop_duplicates()
    assert households["i"].is_unique and set(households["i"]) <= set(clusters.index), t
    want_v = clusters.reindex(households["i"]).to_numpy(dtype=object, na_value="")
    assert (households["v"].to_numpy(dtype=object, na_value="") == want_v).all(), t


def _check_harmonised(frame, country, want):
    """``want``: {wave: (Variable, households)}; a wave left out serves none."""
    count = frame.groupby(["t", "Variable"], observed=True).size()
    assert {t: (v, int(n)) for (t, v), n in count.items() if n} == want
    assert len(count[count > 0]) == len(want)
    assert set(frame["Period"]) == {"year"}
    assert set(frame.index.get_level_values("Basis")) == {"household"}
    assert not frame["Prices"].isin(["spatially adjusted", "temporally adjusted", "real",
                                     "spatially and temporally adjusted"]).any()


# ---------------------------------------------------------------------------
# Malawi
# ---------------------------------------------------------------------------

MALAWI = {
    "2004-05": ("Data/ihs2_pov.dta", "case_id", ""),
    "2010-11": ("Data/Full_Sample/ihs3fc2M_consumption.dta", "case_id", ""),
    "2013-14": ("Data/Round 2 (2013) Consumption Aggregate.dta", "y2_hhid", ""),
    "2016-17": ("Data/Cross_Sectional/ihs4 consumption aggregate.dta", "case_id", "cs-17-"),
    "2019-20": ("Data/Cross_Sectional/ihs5_consumption_aggregate.dta", "case_id", "cs-19-"),
    "2024-25": ("Data/Cross_Sectional/ihs6_consumptionaggregates.dta", "case_id", "cs-24-"),
}


def _malawi(wave):
    return _raw(f"Malawi/{wave}/{MALAWI[wave][0]}")


def _groups(d, stem):
    return d[[f"{stem}{k:02d}" for k in range(1, 13)]].sum(axis=1)


def test_malawi_2004_05_identities():
    d = _malawi("2004-05")
    _same(d.rexpagg, d.rexpfood + d.rexpnfd)
    _same(d.rexpagg, _groups(d, "rexp_cat"))
    _same(d.rexpfood, d.rexp_cat01 + d.rexp_cat11)
    # `rexpagg` is the household's, not a person's: the file's own poverty flag.
    assert ((d.rexpagg / d.hhsize < d.povline) == (d.poor == 1)).all()
    assert ((d.rexpagg < d.povline) == (d.poor == 1)).mean() < 0.7


def test_malawi_2010_11_identities():
    d = _malawi("2010-11")
    _same(d.rexpagg, d.expagg / (d.price_index / 100))
    _same(d.expagg, _groups(d, "exp_cat"))
    _same(d.rexpagg, _groups(d, "rexp_cat"))
    assert not [c for c in d if "size" in c.lower()]


def test_malawi_2013_14_identities():
    d = _malawi("2013-14")
    _same(d.rexpagg, d.pcrexpagg * d.hhsize)
    _same(d.rexpagg, _groups(d, "rexp_cat"))
    assert ((d.pcrexpagg < d.absolute_povline) == (d.poor == 1)).all()


@pytest.mark.parametrize("wave,index", [("2016-17", "price_index"), ("2019-20", "price_indexL"),
                                        ("2024-25", "price_indexL")])
def test_malawi_later_identities(wave, index):
    d = _malawi(wave)
    _same(d.rexpagg, d.expagg / (d[index] / 100))
    _same(d.rexpagg, d.rexpaggpc * d.hhsize)
    if wave == "2024-25":
        _same(d.rexp_cat01, d.exp_cat01 / (d[index] / 100))
        assert (d.exp_cat01 <= d.expagg).all() and (d.rexp_cat01 <= d.rexpagg).all()
        off = (_groups(d, "rexp_cat") / d.rexpagg - 1).abs()
        assert int((off > 1e-4).sum()) == 405 and round(100 * off.max(), 1) == 11.2
    else:
        _same(d.rexpagg, _groups(d, "rexp_cat"))


def test_malawi_2016_17_label_is_wrong():
    """``rexpagg`` is labelled per capita and holds the household's total."""
    d = _malawi("2016-17")
    assert ((d.rexpaggpc < d.pline_2016) == (d.poor == 100)).all()
    assert ((d.rexpagg < d.pline_2016) == (d.poor == 100)).mean() < 0.7


@pytest.mark.parametrize("wave", MALAWI)
def test_malawi_served(wave, served):
    _, key, prefix = MALAWI[wave]
    _check_served("Malawi", served("Malawi"), wave, _malawi(wave), key, _spec("Malawi", wave), prefix=prefix,
                  walk=ll.Country("Malawi").updated_ids.get(wave))


def test_malawi_harmonised(served):
    h = served("Malawi", True)
    _check_harmonised(h, "Malawi", {"2010-11": ("expagg", 12271), "2016-17": ("expagg", 12447),
                                    "2019-20": ("expagg", 11434), "2024-25": ("expagg", 12502)})
    rep = h.attrs["consumption_harmonised"]["Malawi"]
    assert rep["2004-05"]["not_served"]["no_eligible_total"] == 11280
    assert rep["2013-14"]["not_served"]["no_eligible_total"] == 4000


def test_malawi_wave_without_a_household_size(served, monkeypatch):
    """2010-11's file has no size; the strict lever stops that wave and no other."""
    with pytest.warns(ll.null_read_audit.NullReadWarning, match="HouseholdSize"):
        ll.Country("Malawi").consumption(waves=["2010-11"])
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    assert len(ll.Country("Malawi").consumption(waves=["2019-20"])) == 3 * 11434
    with pytest.raises(ll.null_read_audit.NullReadError):
        ll.Country("Malawi").consumption(waves=["2010-11"])


# ---------------------------------------------------------------------------
# Ethiopia
# ---------------------------------------------------------------------------

ETHIOPIA = {
    "2011-12": ("cons_agg_w1.dta", "household_id", 3832),
    "2013-14": ("cons_agg_w2.dta", "household_id2", 5071),
    "2015-16": ("cons_agg_w3.dta", "household_id2", 4717),
    "2018-19": ("cons_agg_w4.dta", "household_id", 6770),
    "2021-22": ("cons_agg_w5.dta", "household_id", 4959),
}


def _ethiopia(wave):
    return _raw(f"Ethiopia/{wave}/Data/{ETHIOPIA[wave][0]}")


@pytest.mark.parametrize("wave", ETHIOPIA)
def test_ethiopia_identities(wave):
    d = _ethiopia(wave)
    late = wave in ("2018-19", "2021-22")
    parts = ["food_cons_ann", "nonfood_cons_ann", "educ_cons_ann"]
    if late:
        parts += ["fafh_cons_ann", "utilities_cons_ann"]
    d = d[d.total_cons_ann.notna()]
    assert len(d) == ETHIOPIA[wave][2]
    _same(d.total_cons_ann, d[parts].sum(axis=1))
    _same(d.nom_totcons_aeq, d.total_cons_ann / d.adulteq)
    if late:
        # Not a rescaling of the nominal series: the index is not in the file.
        ratio = d.spat_totcons_aeq / d.nom_totcons_aeq
        assert ratio.round(4).nunique() > 5


@pytest.mark.parametrize("wave,module,item,spent", [
    ("2011-12", "sect5a_hh_w1.dta", "household_id", "hh_s5aq04"),
    ("2018-19", "sect6a_hh_w4.dta", "household_id", "s6aq04")])
def test_ethiopia_food_is_annual(wave, module, item, spent):
    """52 weeks of the 7-day purchases is by far the most common food amount."""
    bought = _raw(f"Ethiopia/{wave}/Data/{module}").groupby(item)[spent].sum()
    food = _ethiopia(wave).set_index(item)["food_cons_ann"]
    ratio = (food / bought.reindex(food.index))[bought.reindex(food.index) > 0].round(3)
    assert ratio.mode().tolist() == [52.0]
    assert int((ratio == 52).sum()) == {"2011-12": 458, "2018-19": 2050}[wave]


@pytest.mark.parametrize("wave", ETHIOPIA)
def test_ethiopia_served(wave, served):
    _check_served("Ethiopia", served("Ethiopia"), wave, _ethiopia(wave), ETHIOPIA[wave][1],
                  _spec("Ethiopia", wave), walk=ll.Country("Ethiopia").updated_ids.get(wave))


def test_ethiopia_harmonised(served):
    _check_harmonised(served("Ethiopia", True), "Ethiopia",
                      {w: ("total_cons_ann", n) for w, (_, _, n) in ETHIOPIA.items()})


# ---------------------------------------------------------------------------
# Tanzania
# ---------------------------------------------------------------------------

_EXT = "Tanzania/2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/"
TANZANIA = {
    "refresh": ("Tanzania/2020-21/Data/consumption_real_y4.dta", "y4_hhid", 3352),
    "extended": (_EXT + "consumptionnps4_extended_panel.dta", "y4_hhid", 988),
    "2019-20": ("Tanzania/2019-20/Data/consumptionsdd.dta", "sdd_hhid", 1184),
    "2020-21": ("Tanzania/2020-21/Data/consumption_real_y5.dta", "y5_hhid", 4709),
}
_TERMS = ["foodIN", "foodOUT", "educa", "health"]


@pytest.mark.parametrize("name", ["refresh", "2020-21"])
def test_tanzania_total_with_rent_and_durables(name):
    d = _raw(TANZANIA[name][0])
    nf = [c for c in d if c.startswith("nf_") and not c.endswith("_pae")]
    assert len(nf) == 7
    _same(d.expm, d[_TERMS + nf + ["rent_exp", "dur_exp"]].sum(axis=1))
    _same(d.expmR_pae, d.expm / d.fisherb4c4 / d.adulteq * 28 / 365)


@pytest.mark.parametrize("name", ["extended", "2019-20"])
def test_tanzania_total_without_rent_durables_and_clothing(name):
    d = _raw(TANZANIA[name][0])
    rest = ["utilities", "hhexpenses", "transport", "communic", "recreat", "other"]
    _same(d.expm, d[_TERMS + rest].sum(axis=1))
    assert (d.clothing > 0).any() and not {"rent_exp", "dur_exp"} & set(d)
    for v in ("expm", "foodIN", "foodOUT"):
        _same(d[v + "R"], d[v] / d.fisherb4c4)


@pytest.mark.parametrize("name,module,spent", [
    ("extended", _EXT + "hh_sec_j1.DTA", "hh_j04"),
    ("2019-20", "Tanzania/2019-20/Data/HH_SEC_J1.dta", "hh_j04")])
def test_tanzania_food_is_annual_and_the_households(name, module, spent):
    path, key, _ = TANZANIA[name]
    food = _raw(path).set_index(key)["foodIN"]
    bought = _raw(module).groupby(key)[spent].sum().reindex(food.index)
    ratio = (food / bought)[bought > 0].round(3)
    assert ratio.mode().tolist() == [52.0] and (ratio == 52).mean() > 0.1


def test_tanzania_2014_15_served(served):
    got = served("Tanzania").xs("2014-15", level="t")
    refresh, extended = (_raw(TANZANIA[k][0]) for k in ("refresh", "extended"))
    walk = ll.Country("Tanzania").updated_ids.get("2014-15", {})
    ids = {k: set(d.y4_hhid.map(format_id).map(lambda x: walk.get(x, x)))
           for k, d in (("refresh", refresh), ("extended", extended))}
    assert not ids["refresh"] & ids["extended"]
    i = got.index.get_level_values("i")
    whole = got.assign(t="2014-15").set_index("t", append=True)
    for name, raw, spec in (("refresh", refresh, "_REFRESH_CONSUMPTION"),
                            ("extended", extended, "_EXTENDED_CONSUMPTION")):
        part = whole[i.isin(ids[name])]
        assert part.index.get_level_values("i").nunique() == TANZANIA[name][2]
        _check_served("Tanzania", part, "2014-15", raw, "y4_hhid",
                      _spec("Tanzania", "2008-15", spec), walk=walk)
    # What tells the two samples apart, and what makes their totals comparable.
    rent = got.index.get_level_values("Component") == "rent"
    assert set(i[rent]) == ids["refresh"]


@pytest.mark.parametrize("wave", ["2019-20", "2020-21"])
def test_tanzania_later_served(wave, served):
    path, key, _ = TANZANIA[wave]
    _check_served("Tanzania", served("Tanzania"), wave, _raw(path), key, _spec("Tanzania", wave),
                  walk=ll.Country("Tanzania").updated_ids.get(wave))


def test_tanzania_harmonised(served):
    _check_harmonised(served("Tanzania", True), "Tanzania", {
        "2014-15": ("expm", 4340), "2019-20": ("expm", 1184), "2020-21": ("expm", 4709)})


@pytest.mark.parametrize("backend", ["", "make"])
def test_tanzania_a_round_without_an_aggregate_serves_no_other_round(
        backend, served, monkeypatch):
    """The four rounds share a folder and one script, which writes round 4 only.

    Under the make backend a request for round 1 used to come back as the whole
    table; `Logical Table Waves` says which round the script builds.
    """
    assert len(served("Tanzania"))      # the country parquet is there to be mis-served
    if backend:
        monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    tanzania = ll.Country("Tanzania")
    for wave in ("2008-09", "2010-11", "2012-13"):
        assert len(tanzania.consumption(waves=[wave])) == 0, wave
    assert set(tanzania.consumption(waves=["2014-15"]).index.unique("t")) == {"2014-15"}


# ---------------------------------------------------------------------------
# Uganda
# ---------------------------------------------------------------------------

UGANDA = {"2013-14": ("Data/UNPS 2013-14 Consumption Aggregate.dta", "HHID", 3117),
          "2019-20": ("Data1/pov2019_20.dta", "hhid", 3074)}


def _uganda(wave):
    d = _raw(f"Uganda/{wave}/{UGANDA[wave][0]}")
    return d.drop_duplicates()


def test_uganda_identities():
    for wave, base in (("2013-14", "poor_13"), ("2019-20", "poor_2020")):
        d = _uganda(wave)
        d = d[d.nrrexp30.notna()]
        _same(d.welfare, d.cpexp30 / d.equiv)
        assert ((d.welfare < d.spline) == (d[base] == 1)).all(), wave


def test_uganda_2019_20_regional_price_fit():
    """Measure the evidence for a regional adjustment and its limits."""
    u = _uganda("2019-20").query("nrrexp30 > 0").set_index("hhid")

    def total(section, item, leave_out, columns):
        d = _raw(f"Uganda/2019-20/Data1/HH/{section}.dta")
        d = d[~d[item].isin(leave_out)]
        return d.groupby("hhid")[columns].sum().sum(axis=1).reindex(u.index).fillna(0)

    food = total("gsec15b", "CEB01", [], ["CEB07", "CEB09", "CEB11", "CEB013"])
    own = total("gsec15b", "CEB01", [], ["CEB11"])
    month = total("gsec15c", "CEC02", [507], ["CEC05", "CEC07", "CEC09"])
    year = total("gsec15d", "CED02", [606], ["CED03", "CED04", "CED05"])
    ratio = (u.nrrexp30 - month - year * 30 / 365) / (food * 30 / 7)
    index = {(1, 0): .9468, (1, 1): .8580, (2, 0): 1.0218, (2, 1): .8922,
             (3, 0): 1.1082, (3, 1): .9959, (4, 0): 1.0866, (4, 1): 1.0563}
    want = pd.Series([index[k] for k in zip(u.region, u.urban)], index=u.index)
    bought = (food > 0) & (own == 0)
    assert int(bought.sum()) == 633
    gap = (ratio / want - 1).abs()
    for subset in (bought, food > 0):
        modes = ratio[subset].round(4).groupby([u.region, u.urban]).agg(lambda x: x.mode().iat[0])
        assert modes.to_dict() == pytest.approx(index, abs=1e-5)
    assert (gap[bought] < 0.001).sum() == 362
    assert (gap[bought] < 0.05).sum() == 544
    assert (food > 0).sum() == 3053
    assert (gap[food > 0] < 0.05).sum() == 1409
    assert ((ratio[bought] - 1).abs() < 0.001).sum() == 0


@pytest.mark.parametrize("wave", UGANDA)
def test_uganda_served(wave, served):
    raw = _uganda(wave)
    assert int(raw.nrrexp30.notna().sum()) == UGANDA[wave][2]
    _check_served("Uganda", served("Uganda"), wave, raw, UGANDA[wave][1],
                  _spec("Uganda", wave), walk=ll.Country("Uganda").updated_ids.get(wave))


def test_uganda_exact_repeat_is_listed_and_counted(served):
    """GH #2166: the build warns once, and every read lists what it dropped."""
    key = "Uganda::consumption::exact-repeat-dropped"
    raw = _raw("Uganda/2013-14/" + UGANDA["2013-14"][0])
    spec = _spec("Uganda", "2013-14")
    used = [*spec["series"], spec["household_size"]]
    frame = raw[["HHID", *used]].rename(columns={"HHID": "i"}).set_index("i")
    with pytest.warns(consumption.ConsumptionRepeatWarning) as caught:
        consumption.melt_aggregates(frame, **spec)
    uganda = ll.Country("Uganda")
    dropped = uganda.derivation_inputs(key)
    assert len(dropped) == 1 == len(raw) - len(raw.drop_duplicates())
    assert str(caught[0].message).startswith(f"consumption: {len(dropped)} exact repeated")
    for harmonised in (False, True):
        value = served("Uganda", harmonised)
        assert "WaveRepeatsDropped" not in value
        counts = value.attrs["derivations"]["Uganda"][key]
        assert counts["rows"] == 0 and counts["dropped_rows"] == len(dropped)
    # A warm subset must not inherit a drop from an unrequested wave.
    other = uganda.consumption(waves=["2019-20"])
    assert other.attrs["derivations"]["Uganda"][key]["dropped_rows"] == 0
    assert "WaveRepeatsDropped" not in other
    pooled = ll.Feature("consumption")(["Uganda", "Malawi"])
    assert pooled.attrs["derivations"]["Uganda"][key]["dropped_rows"] == 1
    # The household it repeats is served, with the same amounts.
    got = served("Uganda").xs("2013-14", level="t").reset_index()
    kept = got[got.i == dropped.index.get_level_values("i")[0]].set_index("Variable")
    _same(kept.loc[list(spec["series"]), "Consumption"], dropped.iloc[0][list(spec["series"])])


def test_uganda_harmonised_serves_none(served):
    h = served("Uganda", True)
    assert len(h) == 0
    rep = h.attrs["consumption_harmonised"]["Uganda"]
    assert {w: r["not_served"]["no_eligible_total"] for w, r in rep.items()} == {
        w: n for w, (_, _, n) in UGANDA.items()}


# ---------------------------------------------------------------------------
# Nigeria
# ---------------------------------------------------------------------------

#: quarter: aggregate file, households, 30-day spending file and its amount
NIGERIA = {
    "2010Q3": ("2010-11/Data/cons_agg_wave1_visit1.csv", 4933,
               "2010-11/Data/Post Planting Wave 1/Household/sect82_plantingw1.dta", "s8q4"),
    "2011Q1": ("2010-11/Data/cons_agg_wave1_visit2.csv", 4839,
               "2010-11/Data/sect11b_harvestw1.csv", "s11bq4"),
    "2012Q3": ("2012-13/Data/cons_agg_wave2_visit1.csv", 4600,
               "2012-13/Data/sect8b_plantingw2.csv", "s8q4"),
    "2013Q1": ("2012-13/Data/cons_agg_wave2_visit2.csv", 4738,
               "2012-13/Data/Post Harvest Wave 2/Household/sect11b_harvestw2.dta", "s11bq4"),
    "2015Q3": ("2015-16/Data/cons_agg_wave3_visit1.dta", 4590,
               "2015-16/Data/sect8b_plantingw3.dta", "s8q4"),
    "2016Q1": ("2015-16/Data/cons_agg_wave3_visit2.dta", 4579,
               "2015-16/Data/sect11b_harvestw3.dta", "s11bq4"),
}
NIGERIA_LATE = {"2019Q1": ("2018-19/Data/totcons_final.dta", 4976),
                "2024Q1": ("2023-24/Data/totcons_final.dta", 4715)}


@pytest.mark.parametrize("quarter", NIGERIA)
def test_nigeria_totcons_is_annual_and_per_person(quarter):
    path, n, module, spent = NIGERIA[quarter]
    d = _raw("Nigeria/" + path).set_index("hhid")
    items = [c for c in d if c.startswith(("nfd", "fd")) or c == "edtexp"]
    assert len(d) == n
    _same(d.totcons, d[items].sum(axis=1))
    month = _raw("Nigeria/" + module).drop_duplicates(["hhid", "item_cd"])
    for item, code in (("nfdkero", 301), ("nfdfwood", 307)):
        paid = month[month.item_cd == code].set_index("hhid")[spent].reindex(d.index)
        household = d[item] * d.hhsize
        both = (paid > 0) & (household > 0)
        exact = ((household / paid)[both] * 30 / 365 - 1).abs() < 1e-3
        assert both.sum() > 800 and exact.mean() > 0.975, (quarter, item)


def test_nigeria_2018_19_index():
    d = _raw("Nigeria/" + NIGERIA_LATE["2019Q1"][0])
    _same(d.totcons_adj, d.totcons_pc / d.reg_def_mean)


@pytest.mark.parametrize("quarter", [*NIGERIA, *NIGERIA_LATE])
def test_nigeria_served(quarter, served):
    path = {**NIGERIA, **NIGERIA_LATE}[quarter][0]
    _check_served("Nigeria", served("Nigeria"), quarter, _raw("Nigeria/" + path), "hhid",
                  _spec("Nigeria", path.split("/")[0]),
                  walk=ll.Country("Nigeria").updated_ids.get(quarter))


def test_nigeria_one_annual_observation_for_two_visits(served):
    """2018-19 and 2023-24: nothing at the post-planting quarter, by design."""
    assert set(served("Nigeria").index.get_level_values("t")) == {*NIGERIA, *NIGERIA_LATE}


def test_nigeria_harmonised(served):
    h = served("Nigeria", True)
    _check_harmonised(h, "Nigeria", {
        **{q: ("totcons", v[1]) for q, v in NIGERIA.items()}, "2019Q1": ("totcons_pc", 4976)})
    assert h["Derivation"].str.contains(consumption.PER_CAPITA_KEY, regex=False).all()
    native = served("Nigeria").reset_index()
    native = native[native.Variable.isin(["totcons", "totcons_pc"])].set_index(["t", "i"])
    got = h.reset_index().set_index(["t", "i"])["Consumption"]
    _same(got, (native.Consumption * native.HouseholdSize).reindex(got.index))


# ---------------------------------------------------------------------------
# Feature
# ---------------------------------------------------------------------------

STAGE2 = ["Ethiopia", "Malawi", "Nigeria", "Tanzania", "Uganda"]


def test_feature_declares_every_country():
    assert set(STAGE2) <= set(ll.Feature("consumption").countries)


@pytest.mark.parametrize("harmonised", [False, True])
def test_feature_assembles_and_serializes(tmp_path, served, harmonised):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = ll.Feature("consumption")(STAGE2, harmonised=harmonised)
    assert set(df.index.names) == {"country", "t", "v", "i", "Component", "Basis", "Variable"}
    want = {c: len(served(c, harmonised)) for c in STAGE2}
    got = df.groupby(level="country", observed=True).size().to_dict()
    assert got == {c: n for c, n in want.items() if n}      # Uganda has no harmonised row
    if harmonised:
        # `Feature` says so, and carries the reports of the countries it keeps.
        assert any(str(w.message) == "No data for consumption in Uganda" for w in caught)
        assert set(df.attrs[consumption.ATTRS_KEY]) == set(STAGE2) - {"Uganda"}
    path = tmp_path / "consumption.parquet"
    df.to_parquet(path)
    pd.testing.assert_frame_equal(pd.read_parquet(path), df, check_dtype=False,
                                  check_index_type=False)
