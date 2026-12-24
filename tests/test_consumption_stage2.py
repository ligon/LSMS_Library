"""GH #2212 stage 2: the aggregates of the five LSMS-ISA countries, on the data.

For each wave: the exact identities its conventions rest on, that every value
the file releases is served on the right household and unchanged, that every
household joins to ``sample()``, and what ``harmonised=True`` serves.
"""
from __future__ import annotations

import ast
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


def _spec(country, folder):
    for p in (Path(countries_root()) / country / folder / "_").glob("*.py"):
        for node in ast.parse(p.read_text()).body:
            if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "_CONSUMPTION":
                return ast.literal_eval(node.value)
    raise KeyError((country, folder))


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


def _check_served(frame, t, raw, key, spec, *, prefix="", walk=None, n_unmatched=0):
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
    # An aggregate `sample()` has no household for would be served with v NA.
    households = got.reset_index()[["i", "v"]].drop_duplicates()
    assert int(households["v"].isna().sum()) == n_unmatched, t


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
    _check_served(served("Malawi"), wave, _malawi(wave), key, _spec("Malawi", wave), prefix=prefix,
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
