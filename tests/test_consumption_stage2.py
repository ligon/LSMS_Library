"""GH #2212 stage 2: the aggregates of the five LSMS-ISA countries, on the data.

For each wave: the exact identities its conventions rest on, that every value
the file releases is served on the right household and unchanged, that every
household joins to ``sample()``, and what ``harmonised=True`` serves.
"""
from __future__ import annotations

import ast
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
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
        assert int((off > 1e-4).sum()) == 405 and off.max() < 0.12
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
