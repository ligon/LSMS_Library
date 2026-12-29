"""GH #2212 / #2166: the producers' consumption aggregates, data-free.

The ``consumption`` table (``lsms_library/consumption.py``): the build-time
melt and GH #2166's reader rules, the read-time ``Currency`` column and
many-to-many refusal, ``consumption(harmonised=True)``, the kwarg gate, the
derivation registry entries and the canonical and country registrations.
The tests that read the producers' files are in ``test_consumption_data.py``.
"""
from __future__ import annotations

import ast
import re
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
import lsms_library.consumption  # noqa: F401
import lsms_library.country  # noqa: F401
import lsms_library.derivations  # noqa: F401
import lsms_library.feature  # noqa: F401
from lsms_library.paths import countries_root

# By module, never by attribute: `ll.derivations` is the public function.
C = sys.modules["lsms_library.country"]
D = sys.modules["lsms_library.derivations"]
F = sys.modules["lsms_library.feature"]
K = sys.modules["lsms_library.consumption"]

EHCVM = ["Benin", "Burkina_Faso", "CotedIvoire", "Guinea-Bissau", "Mali", "Niger",
         "Senegal", "Togo"]
#: Stage 2: each wired wave's module names its own series and their evidence.
STAGE2 = ["Ethiopia", "Malawi", "Nigeria", "Tanzania", "Uganda"]
WIRED = sorted(EHCVM + ["EthiopiaRHS"] + STAGE2)
ECVMA = {
    "2011-12": "NER_2011_ECVMA_v01_M_Stata8/ECVMA2011_Welfare_en.dta",
    "2014-15": "NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2014welfare_T1c.dta",
}


def _wide(rows, index=("t", "i")):
    return pd.DataFrame(rows).set_index(list(index))


SPEC = {
    "tot": ("total", "household", "year", None, None),
    "food": ("food", "household", "year", "nominal", None),
    "rpc": ("total", "per capita", "month", "real", "2013"),
}


def _melt(df, **kw):
    kw.setdefault("household_size", "size")
    return K.melt_aggregates(df, SPEC, **kw)


# ---------------------------------------------------------------------------
# Build time: the melt and rules 1 / 2
# ---------------------------------------------------------------------------

def test_periods_are_recall_periods():
    from lsms_library.recall import PERIOD_DAYS
    assert set(K.PERIODS) == set(PERIOD_DAYS)


def test_melt_serves_one_row_per_household_and_series():
    df = _wide([
        {"t": "w", "i": "1", "tot": 100.0, "food": 60.0, "rpc": 5.0, "size": 4},
        {"t": "w", "i": "2", "tot": 50.0, "food": np.nan, "rpc": 2.0, "size": 2},
    ])
    out = _melt(df)
    assert list(out.index.names) == ["t", "i", "Component", "Basis", "Variable"]
    assert not out.index.has_duplicates
    # A missing series value is no row, never a zero.
    assert len(out) == 5
    assert ("w", "2", "food", "household", "food") not in out.index
    row = out.loc[("w", "1", "total", "per capita", "rpc")]
    assert row["Consumption"] == 5.0 and row["HouseholdSize"] == 4.0
    assert row["Period"] == "month" and row["Prices"] == "real" and row["PriceBase"] == "2013"
    tot = out.loc[("w", "1", "total", "household", "tot")]
    assert pd.isna(tot["Prices"]) and pd.isna(tot["PriceBase"]) and tot["Period"] == "year"
    for col in ("Period", "Prices", "PriceBase"):
        assert str(out[col].dtype).startswith("string")


def test_melt_without_a_household_size_serves_the_column_empty():
    """Malawi 2010-11: the file has none, and the declared column must still be there."""
    out = K.melt_aggregates(pd.DataFrame({"x": [1.0, 2.0]}, index=pd.Index(["a", "b"], name="i")),
                            {"x": ("total", "household", "year", None, None)})
    assert out["HouseholdSize"].isna().all() and out["HouseholdSize"].dtype == "float64"


def test_melt_carries_columns_onto_each_row():
    df = _wide([{"t": "w", "i": "1", "tot": 1.0, "food": 1.0, "rpc": 1.0, "size": 1, "p": 7.0}])
    out = _melt(df, carry={"Index": "p"})
    assert (out["Index"] == 7.0).all() and len(out) == 3


def test_rule1_exact_repeat_dropped_and_counted():
    row = {"t": "w", "i": "1", "tot": 1.0, "food": 1.0, "rpc": 1.0, "size": 1}
    df = _wide([row, dict(row), {**row, "i": "2"}])
    with pytest.warns(K.ConsumptionRepeatWarning, match="1 exact repeated"):
        out = _melt(df)
    assert len(out) == 6


@pytest.mark.parametrize("n", [0, 2])
def test_uganda_counts_repeated_inputs_once_per_wave_even_after_caching(n, tmp_path):
    """Count deleted source lines, not the long series or the households left."""
    from importlib import import_module
    from lsms_library import local_tools

    module = import_module("lsms_library.countries.Uganda.2013-14._.mapping")
    row = {"t": "2013-14", "i": "1", "nrrexp30": 9., "cpexp30": 6., "welfare": 3., "hsize": 2}
    source = _wide([row] * (1 + n) + [dict(row, i="2")])
    key = "Uganda::consumption::exact-repeat-dropped"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", K.ConsumptionRepeatWarning)
        wave = module.consumption(source)
    assert len(wave) == 6
    path = tmp_path / "consumption.parquet"
    local_tools.to_parquet(wave, path, absolute_path=True, cache_hash="test")
    cached = pd.read_parquet(path)
    D.attach(cached, "Uganda", "consumption")
    for harmonised in (False, True):
        got = K.serve(cached, "Uganda", harmonised=harmonised)
        assert "WaveRepeatsDropped" not in got
        record = got.attrs["derivations"]["Uganda"][key]
        assert record["dropped_rows"] == n and record["rows"] == 0
        assert len(got) == (0 if harmonised else 6)


def test_rule2_conflicting_rows_refused():
    row = {"t": "w", "i": "1", "tot": 1.0, "food": 1.0, "rpc": 1.0, "size": 1}
    df = _wide([row, {**row, "tot": 2.0}])
    with pytest.raises(K.ConsumptionKeyError, match="rule 2"):
        _melt(df)
    assert not issubclass(K.ConsumptionKeyError, (KeyError, ValueError, RuntimeError))


@pytest.mark.parametrize("bad", [
    {"x": ("total", "household", "year", None, None)},          # not in the frame
    {"tot": ("grand", "household", "year", None, None)},
    {"tot": ("total", "per person", "year", None, None)},
    {"tot": ("total", "household", "annual", None, None)},
    {"tot": ("total", "household", "year", "deflated", None)},
    {"tot": ("total", "household", "year", "real", None)},       # real needs a base
    {"tot": ("total", "household", "year", None, "")},
    {"tot": ("total", "household")},
])
def test_spec_outside_the_vocabulary_is_refused(bad):
    df = _wide([{"t": "w", "i": "1", "tot": 1.0}])
    with pytest.raises(K.ConsumptionSpecError):
        K.melt_aggregates(df, bad)


def test_a_column_the_spec_does_not_name_is_refused():
    df = _wide([{"t": "w", "i": "1", "tot": 1.0, "food": 1.0, "rpc": 1.0, "size": 1, "z": 0}])
    with pytest.raises(K.ConsumptionSpecError, match="not in the spec"):
        _melt(df)


def test_ehcvm_spec():
    assert K.EHCVM_WELFARE == {
        "dtot": ("total", "household", "year", None, None),
        "dali": ("food", "household", "year", None, None),
        "dnal": ("nonfood", "household", "year", None, None),
    }
    assert K.EHCVM_HOUSEHOLD_SIZE == "hhsize"
    assert "pcexp" not in K.EHCVM_WELFARE          # ruling S2 (a)


# ---------------------------------------------------------------------------
# Read time: harmonise
# ---------------------------------------------------------------------------

def _served(rows):
    """A served-shape frame: (t, v, i, Component, Basis, Variable)."""
    df = pd.DataFrame(rows)
    for col in ("Period", "Prices", "PriceBase"):
        df[col] = df.get(col, pd.Series([None] * len(df))).astype("string")
    df["Currency"] = "XOF"
    return df.set_index(["t", "v", "i", "Component", "Basis", "Variable"])


def _r(i, comp, basis, var, value, period, prices=None, size=4.0, t="w", v="c1"):
    return {"t": t, "v": v, "i": i, "Component": comp, "Basis": basis, "Variable": var,
            "Consumption": value, "Period": period, "Prices": prices, "PriceBase": None,
            "HouseholdSize": size}


def test_harmonise_rungs_and_keys():
    df = _served([
        _r("a", "total", "household", "dtot", 1200.0, "year"),            # rung 0
        _r("a", "food", "household", "dali", 700.0, "year"),
        _r("b", "total", "household", "cons", 100.0, "month", "nominal"),  # rung 1
        _r("b", "total", "per capita", "rpc", 9.0, "month",
           "spatially and temporally adjusted"),
        _r("c", "total", "per capita", "pc", 10.0, "month", "nominal", size=3.0),  # rung 2
        _r("d", "total", "household", "x", 5.0, None),                     # period unknown
        _r("e", "total", "per capita", "y", 5.0, "year", size=0.0),        # bad size
        _r("f", "total", "household", "z", 5.0, "year", "real"),           # not eligible
        _r("g", "food", "household", "dali", 5.0, "year"),                 # no total
    ])
    out = K.harmonise(df, "Someland")
    assert list(out.index.names) == list(df.index.names)
    got = out["Consumption"].droplevel(["t", "v", "Component", "Basis"])
    assert got.to_dict() == {("a", "dtot"): 1200.0, ("b", "cons"): 1200.0,
                             ("c", "pc"): 360.0}
    assert set(out.index.get_level_values("Basis")) == {"household"}
    assert set(out.index.get_level_values("Component")) == {"total"}
    assert (out["Period"] == "year").all()
    keys = out["Derivation"].droplevel(["t", "v", "Component", "Basis"]).to_dict()
    assert keys[("a", "dtot")] == K.HARMONISED_KEY
    assert keys[("b", "cons")] == f"{K.HARMONISED_KEY}+{K.ANNUALISED_KEY}"
    assert keys[("c", "pc")] == f"{K.HARMONISED_KEY}+{K.ANNUALISED_KEY}+{K.PER_CAPITA_KEY}"
    # The source's Prices rides along: an unstated basis stays NA (ruling S1 (b)).
    assert pd.isna(out.xs("a", level="i")["Prices"]).all()
    assert (out.xs("b", level="i")["Prices"] == "nominal").all()
    rep = out.attrs[K.ATTRS_KEY]["Someland"]["w"]
    assert rep == {
        "households": 7, "served": 3, "as_served": 1, "annualised": 1,
        "per_capita_to_household": 1, "prices_not_stated": 1,
        "not_served": {"period_not_stated": 1, "household_size_invalid": 1,
                       "no_eligible_total": 2},
    }


def test_harmonise_prefers_household_then_nominal_and_refuses_a_tie():
    df = _served([
        _r("a", "total", "household", "h_ns", 10.0, "year"),
        _r("a", "total", "household", "h_nom", 20.0, "year", "nominal"),
        _r("a", "total", "per capita", "pc", 1.0, "year", "nominal"),
    ])
    out = K.harmonise(df, "S")
    assert out.index.get_level_values("Variable").tolist() == ["h_nom"]
    tied = _served([
        _r("a", "total", "household", "one", 10.0, "year", "nominal"),
        _r("a", "total", "household", "two", 20.0, "year", "nominal"),
    ])
    with pytest.raises(K.ConsumptionHarmoniseError, match="equally eligible"):
        K.harmonise(tied, "S")


@pytest.mark.parametrize("later", [
    _r("a", "total", "household", "B", 10.0, "month", "nominal"),            # rung 1
    _r("a", "total", "per capita", "B", 50.0, "year", "nominal", size=2.0),  # rung 2
], ids=["annualised-nominal", "per-capita-nominal"])
def test_harmonise_an_earlier_rung_beats_a_nominal_later_one(later):
    """PR #2262 review, finding 2: the first rung with an eligible row wins,
    and ``nominal`` is preferred only within it.  Ranked apart, the rung and
    the price minima fell on different rows and the household was served
    nothing."""
    df = _served([_r("a", "total", "household", "A", 100.0, "year"), later])
    out = K.harmonise(df, "S")
    assert out.index.get_level_values("Variable").tolist() == ["A"]
    assert out["Consumption"].tolist() == [100.0]
    rep = out.attrs[K.ATTRS_KEY]["S"]["w"]
    assert rep["served"] == 1 and rep["as_served"] == 1
    assert rep["not_served"]["no_eligible_total"] == 0


@pytest.mark.parametrize("prices", [p for p in K.PRICES if p != "nominal"])
def test_harmonise_never_serves_a_deflated_total(prices):
    """Ruling S1 (b): only a ``nominal`` or unstated total is eligible.  Every
    other value of ``PRICES`` names an adjusted amount, on either Basis, and
    never displaces an eligible row (PR #2262 review, finding 3)."""
    for basis in ("household", "per capita"):
        row = _r("a", "total", basis, "adj", 5.0, "year", prices)
        df = _served([row])
        if prices == "real":
            df["PriceBase"] = pd.array(["2010"], dtype="string")
        out = K.harmonise(df, "S")
        assert len(out) == 0, (prices, basis)
        assert out.attrs[K.ATTRS_KEY]["S"]["w"]["not_served"]["no_eligible_total"] == 1
        beside = _served([row, _r("a", "total", "household", "ns", 9.0, "month")])
        got = K.harmonise(beside, "S")
        assert got.index.get_level_values("Variable").tolist() == ["ns"], (prices, basis)


def test_harmonise_keeps_a_household_with_no_cluster():
    df = _served([_r("a", "total", "household", "dtot", 5.0, "year", v=None)])
    out = K.harmonise(df, "S")
    assert len(out) == 1
    assert out.attrs[K.ATTRS_KEY]["S"]["w"]["served"] == 1


def test_serve_and_harmonise_an_empty_frame():
    """A wave subset with no consumption rows serves 0 rows, not an error."""
    df = _served([_r("a", "total", "household", "dtot", 5.0, "year")]).iloc[:0]
    out = K.serve(df.drop(columns="Currency"), "Mali", harmonised=True)
    assert len(out) == 0 and list(out.index.names) == list(df.index.names)
    assert out.attrs[K.ATTRS_KEY] == {"Mali": {}}


def test_harmonise_week_and_day_factors():
    df = _served([
        _r("a", "total", "household", "wk", 7.0, "week", "nominal"),
        _r("b", "total", "household", "dy", 1.0, "day", "nominal"),
    ])
    out = K.harmonise(df, "S")["Consumption"].droplevel(["t", "v", "Component", "Basis", "Variable"])
    assert out["a"] == pytest.approx(365.25) and out["b"] == pytest.approx(365.25)


def test_harmonise_keeps_the_native_dtypes():
    """The served table's nullable Float64 survives, so a harmonised row
    compares equal to the native row it was taken from."""
    df = _served([_r("a", "total", "household", "dtot", 5.0, "year"),
                  _r("b", "total", "household", "cons", 1.0, "month", "nominal")])
    df["Consumption"] = df["Consumption"].astype("Float64")
    out = K.harmonise(df, "S")
    assert out["Consumption"].dtype == "Float64"
    assert str(out["Period"].dtype).startswith("string")
    assert out["Consumption"].tolist() == [5.0, 12.0]


# ---------------------------------------------------------------------------
# Read time: Currency and the many-to-many refusal (rule 4)
# ---------------------------------------------------------------------------

def test_serve_adds_currency_per_wave():
    df = _served([_r("a", "total", "household", "dtot", 1.0, "year", t="2018-19")]).drop(columns="Currency")
    out = K.serve(df, "Mali")
    assert out["Currency"].tolist() == ["XOF"]
    out = K.serve(df.rename(index={"2018-19": "2004"}), "EthiopiaRHS")
    assert out["Currency"].tolist() == ["ETB"]


def test_rule3_an_aggregate_sample_lacks_is_reported_by_site_i(monkeypatch):
    """GH #2166 rule 3, the half that is reported: the v-join leaves ``v`` NA
    on a household ``sample()`` lacks, and ``consumption``'s canonical index
    names ``v``, so ``_finalize_result``'s Site I warns and files a report.
    (The other half, a ``sample()`` household with no aggregate, is reported
    by no call.)"""
    N = sys.modules["lsms_library.null_index_audit"]
    monkeypatch.setattr(N, "_NULL_INDEX_LEDGER", {})
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    levels = C._canonical_index_levels()["consumption"]
    assert "v" in levels
    df = _served([_r("a", "total", "household", "dtot", 5.0, "year"),
                  _r("b", "total", "household", "dtot", 6.0, "year", v=None)])
    with pytest.warns(N.NullIndexKeyWarning, match="consumption"):
        out = N.check_index_levels(df, list(levels), country="Mali", table="consumption")
    assert out is df
    reports = N.null_index_reports(country="Mali", table="consumption")
    found = [(f["level"], f["n_nan"]) for r in reports for f in r["findings"]]
    assert found == [("v", 1)]


def test_rule4_many_to_many_refused():
    ok = _served([_r("a", "total", "household", "dtot", 1.0, "year")])
    K.check_join(ok, "S")
    doubled = pd.concat([ok, ok])
    with pytest.raises(K.ConsumptionJoinError, match="many-to-many"):
        K.check_join(doubled, "S")
    two_v = _served([_r("a", "total", "household", "dtot", 1.0, "year", v="c1"),
                     _r("a", "food", "household", "dali", 1.0, "year", v="c2")])
    with pytest.raises(K.ConsumptionJoinError, match="more than one"):
        K.serve(two_v, "S")


# ---------------------------------------------------------------------------
# The kwarg gate (one rule for Country and Feature, GH #1911)
# ---------------------------------------------------------------------------

def test_gate():
    assert C._check_table_kwargs("consumption", harmonised=True)["harmonised"] is True
    assert C._check_table_kwargs("shocks")["harmonised"] is False
    with pytest.raises(TypeError, match="only 'consumption' accepts it"):
        C._check_table_kwargs("shocks", harmonised=True)
    with pytest.raises(ValueError, match="True or False"):
        C._check_table_kwargs("consumption", harmonised="yes")
    assert "harmonised" in F._TABLE_GATED_KWARGS


def test_feature_refuses_harmonised_on_another_table_up_front(monkeypatch):
    def refuse(name, **kwargs):
        raise AssertionError(f"Feature built {name} before refusing")
    monkeypatch.setattr(ll, "Country", refuse)
    f = F.Feature("shocks")
    object.__setattr__(f, "_countries", ["Alpha"])
    with pytest.raises(TypeError, match="only 'consumption' accepts it"):
        f(harmonised=True)


def test_feature_carries_the_harmonised_report():
    # By name, not position: other lanes append carriers too.
    carrier, = [c for c in F._ATTRS_CARRIERS if c.name == "consumption_harmonised"]
    assert carrier.keys == (K.ATTRS_KEY,) and not carrier.per_country
    assert K.merge_attrs in {c.cell_contents for c in carrier.attach.__closure__}
    a = {K.ATTRS_KEY: {"Mali": {"2018-19": {"served": 1}}}}
    b = {K.ATTRS_KEY: {"Niger": {"2018-19": {"served": 2}}}}
    assert K.merge_attrs([a, b]) == {"Mali": {"2018-19": {"served": 1}},
                                     "Niger": {"2018-19": {"served": 2}}}


class _FakeCountry:
    """A served-shape `consumption` frame whose conventions are all NA."""

    def __init__(self, name):
        self.name = name

    def consumption(self, **kwargs):
        df = _served([_r(self.name[0].lower(), "total", "household", "dtot", 5.0, "year")])
        df["Period"] = pd.array([pd.NA], dtype="string")
        return df


def test_feature_keeps_all_na_convention_columns(monkeypatch):
    """Ruling S1 (b): an unstated convention stays visible as NA on a pooled
    frame, though Feature drops other all-NA columns before the concat."""
    monkeypatch.setattr(ll, "Country", lambda name, **kw: _FakeCountry(name))
    f = F.Feature("consumption")
    object.__setattr__(f, "_countries", ["Alpha", "Beta"])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = f()
    assert set(K.CONVENTION_COLUMNS) <= set(df.columns)
    assert df[list(K.CONVENTION_COLUMNS)].isna().all().all()
    assert len(df) == 2


# ---------------------------------------------------------------------------
# The registry's inputs callables
# ---------------------------------------------------------------------------

def test_inputs_read_the_served_table_decoded(monkeypatch):
    """PR #2262 review, finding 1.  ``call_inputs`` runs an inputs callable
    with missing-value decoding off; these read the served table through the
    Country API, which on a cold root builds and caches it, so they must turn
    decoding back on for that call, and restore the flag after."""
    M = sys.modules["lsms_library.missing_codes"]
    seen = []

    class Probe:
        def __init__(self, name, **kw):
            pass

        def consumption(self, **kw):
            seen.append(M._NATIVE.get())
            return _served([_r("a", "total", "household", "dtot", 5.0, "year")])

    monkeypatch.setattr(C, "Country", Probe)
    rec = D.records_for("Mali", "consumption")[K.HARMONISED_KEY]
    out = D.call_inputs(rec, country="Mali")
    with M.native():
        K.harmonised_inputs("Mali")
        assert M._NATIVE.get() is True
    assert M._NATIVE.get() is False
    assert seen == [False, False] and len(out) == 1


def test_inputs_are_the_rows_harmonise_chose(monkeypatch):
    """PR #2262 review, finding 5: annualised and per-capita inputs are the
    native rows the harmonised total was scaled from, not every candidate."""
    frame = _served([
        _r("a", "total", "household", "cons", 100.0, "month", "nominal"),   # chosen, annualised
        _r("a", "total", "per capita", "rpc", 9.0, "month",
           "spatially and temporally adjusted"),                            # not eligible
        _r("a", "food", "household", "food", 50.0, "month"),
        _r("b", "total", "household", "dtot", 1200.0, "year"),              # chosen as stated
        _r("c", "total", "per capita", "pc", 10.0, "month", "nominal", size=3.0),  # chosen, rung 2
        _r("d", "total", "household", "x", 5.0, None),                      # no stated period
    ])
    monkeypatch.setattr(K, "_native", lambda country, wave: frame)

    def chosen(df):
        return sorted(zip(df.index.get_level_values("i"), df.index.get_level_values("Variable")))

    assert chosen(K.harmonised_inputs("S")) == [("a", "cons"), ("a", "rpc"), ("b", "dtot"),
                                                ("c", "pc"), ("d", "x")]
    assert chosen(K.annualised_inputs("S")) == [("a", "cons"), ("c", "pc")]
    assert chosen(K.per_capita_inputs("S")) == [("c", "pc")]
    empty = frame.iloc[:0]
    monkeypatch.setattr(K, "_native", lambda country, wave: empty)
    assert len(K.annualised_inputs("S")) == 0


# ---------------------------------------------------------------------------
# Evidence for each stated convention (ruling S5)
# ---------------------------------------------------------------------------

FIELDS = ("Component", "Basis", "Period", "Prices", "PriceBase")


def _module_literal(path, name):
    """A module-level literal, read with ``ast``: a country module is never
    imported here (it may read data at import)."""
    for node in ast.parse(Path(path).read_text()).body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == name
                                                for t in node.targets):
            return ast.literal_eval(node.value)
    raise KeyError(name)


def _specs(path):
    """The module-level consumption specs of one wave module, by name."""
    return {node.targets[0].id: ast.literal_eval(node.value)
            for node in ast.parse(path.read_text()).body
            if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id.endswith("_CONSUMPTION")}


def _wave_modules(country):
    return {p.parent.parent.name: p
            for p in sorted((Path(countries_root()) / country).glob("*/_/*.py")) if _specs(p)}


def _spec_cases():
    yield "EHCVM", K.EHCVM_WELFARE, K.EHCVM_WELFARE_EVIDENCE
    erhs = Path(countries_root()) / "EthiopiaRHS" / "_" / "ethiopiarhs.py"
    evidence = _module_literal(erhs, "_CONSUMPTION_EVIDENCE")
    for wave, spec in _module_literal(erhs, "_CONSUMPTION").items():
        yield f"EthiopiaRHS-{wave}", spec["series"], evidence
    for country in [*STAGE2, "Niger"]:
        for wave, path in _wave_modules(country).items():
            for name, spec in _specs(path).items():
                yield (f"{country}-{wave}-{name}", spec["series"],
                       _module_literal(path, name + "_EVIDENCE"))


@pytest.mark.parametrize("name,series,evidence", list(_spec_cases()),
                         ids=[c[0] for c in _spec_cases()])
def test_every_stated_convention_has_evidence(name, series, evidence):
    """Each stated Basis, Period, Prices and PriceBase names its evidence.

    ``derived-from-data`` must state an exact identity; an ``inequality`` may
    stand for a Basis (which takes a value) but never for a convention column,
    which is NA where nothing better is known (PR #2262 review, finding 5).
    """
    for var, conv in series.items():
        stated = dict(zip(FIELDS, conv))
        covered = {}
        for key, ev in (evidence.get(var) or {}).items():
            for field in key.split(", "):
                assert field not in covered, (name, var, field, "overlapping evidence")
                covered[field] = ev
        for field in ("Basis",) + K.CONVENTION_COLUMNS:
            if stated[field] is None:
                continue
            assert field in covered, (name, var, field)
            kind, text = covered[field]
            assert kind in K.EVIDENCE_KINDS and kind != "not-stated", (name, var, field, kind)
            # The cross-file checks are restricted to the exact series below.
            if (name, var, field) == ("Uganda-2019-20-_CONSUMPTION", "nrrexp30", "Prices"):
                assert kind == "regional-price-fit" and "nominal" in text
            elif (name == "Niger-2014-15-_CONSUMPTION" and field == "Prices"
                  and var in {"dalim", "dtot", "pcexp"}):
                assert kind == "regional-price-fit" and "visit 2" in text
            else:
                assert kind != "regional-price-fit"
            if (name in {f"Nigeria-{w}-_CONSUMPTION" for w in ("2010-11", "2012-13", "2015-16")}
                    and var == "totcons" and field in ("Basis", "Period")):
                assert kind == "annualisation-check" and "365/30" in text
            else:
                assert kind != "annualisation-check"
            if kind == "derived-from-data":
                assert " = " in text and "<=" not in text, (name, var, field, text)
            if kind == "inequality":
                assert field == "Basis", (name, var, field)
                assert "<=" in text or ">=" in text, (name, var, field, text)


# ---------------------------------------------------------------------------
# Derivation registry
# ---------------------------------------------------------------------------

def test_registry_entries():
    recs = D.framework_records()
    h, a, p = (recs[k] for k in K.HARMONISE_KEYS)
    # Neither Uganda wave has a total classified as nominal or price-unknown.
    assert sorted(h.countries) == [c for c in WIRED if c != "Uganda"]
    assert a.countries == ["EthiopiaRHS"]
    assert p.countries == ["Nigeria"]
    for rec in (h, a, p):
        assert D.resolve_callable(rec.function) is K.harmonise
        D.resolve_callable(rec.inputs)
        assert all(x["basis"] in D.BASES for x in rec.assumptions)
    assert any("S1 (b)" in x.get("evidence", "") for x in h.assumptions)
    mine = set(K.HARMONISE_KEYS)
    assert set(D.records_for("Mali", "consumption")) & mine == {K.HARMONISED_KEY}
    assert set(D.records_for("EthiopiaRHS", "consumption")) & mine == {
        K.HARMONISED_KEY, K.ANNUALISED_KEY}
    assert not set(D.records_for("Uganda", "consumption")) & mine


def test_a_default_frame_does_not_list_the_harmonise_entries():
    df = _served([_r("a", "total", "household", "dtot", 1.0, "year")])
    C._attach_table_derivations(df, "Mali", "consumption")
    assert K.HARMONISED_KEY not in (df.attrs.get("derivations") or {}).get("Mali", {})
    out = K.harmonise(df, "Mali")
    assert out.attrs["derivations"]["Mali"][K.HARMONISED_KEY]["rows"] == 1


# ---------------------------------------------------------------------------
# Registration: canonical and per country
# ---------------------------------------------------------------------------

def _data_info():
    return yaml.safe_load((Path(ll.__file__).parent / "data_info.yml").read_text())


def _scheme(country):
    text = (Path(countries_root()) / country / "_" / "data_scheme.yml").read_text()
    text = re.sub(r"!make", "", text)
    return yaml.safe_load(text)["Data Scheme"]


def test_canonical_registration():
    info = _data_info()
    assert info["Index Info"]["index_info"]["consumption"] == "(t, v, i, Component, Basis, Variable)"
    cols = info["Columns"]["consumption"]
    assert {"Consumption", "HouseholdSize"} <= {c for c, m in cols.items() if m.get("required")}
    # NA by ruling where unstated, so optional, as every country scheme has them.
    for col in K.CONVENTION_COLUMNS:
        assert cols[col].get("optional") and not cols[col].get("required"), col
        for country in WIRED:
            assert _scheme(country)["consumption"][col].get("optional"), (country, col)
    assert not any(m.get("monetary") for m in cols.values())


@pytest.mark.parametrize("country", WIRED)
def test_country_declares_the_long_table(country):
    t = _scheme(country)["consumption"]
    assert t["index"] == "(t, i, Component, Basis, Variable)"
    assert "v" not in t["index"]


_ST = "spatially and temporally adjusted"
_HY = ("household", "year")
_NG = ("per capita", "year", None, None)
_AEQ = ("per adult equivalent", "year", "spatially adjusted", None)

#: Every stage-2 total, written out here a second time so that a changed word in
#: a wave module is a changed test: (Basis, Period, Prices, PriceBase).
TOTALS = {
    "Ethiopia": {
        **{w: {"total_cons_ann": (*_HY, "nominal", None)}
           for w in ("2011-12", "2013-14", "2015-16")},
        **{w: {"total_cons_ann": (*_HY, "nominal", None), "spat_totcons_aeq": _AEQ}
           for w in ("2018-19", "2021-22")}},
    "Malawi": {
        "2004-05": {"rexpagg": (*_HY, _ST, "national February/March 2004")},
        "2010-11": {"expagg": (*_HY, "nominal", None),
                    "rexpagg": (*_HY, _ST, "national Feb/Mar 2010")},
        "2013-14": {"rexpagg": (*_HY, _ST, "national March 2013")},
        "2016-17": {"expagg": (*_HY, "nominal", None), "rexpagg": (*_HY, _ST, "April 2016")},
        "2019-20": {"expagg": (*_HY, "nominal", None),
                    "rexpagg": (*_HY, _ST, "national April 2019")},
        "2024-25": {"expagg": (*_HY, "nominal", None), "rexpagg": (*_HY, _ST, "July 2024")}},
    "Nigeria": {
        **{w: {"totcons": _NG} for w in ("2010-11", "2012-13", "2015-16")},
        "2018-19": {"totcons_pc": ("per capita", "year", "nominal", None),
                    "totcons_adj": ("per capita", "year", _ST, "2018-19")},
        "2023-24": {"totcons_adj": ("per capita", "year", _ST, "2023")}},
    "Tanzania": {
        "2008-15_REFRESH_CONSUMPTION": {"expm": (*_HY, "nominal", None)},
        "2008-15_EXTENDED_CONSUMPTION": {"expm": (*_HY, "nominal", None),
                                         "expmR": (*_HY, _ST, "NPS round 4 (2014-15)")},
        "2019-20": {"expm": (*_HY, "nominal", None), "expmR": (*_HY, _ST, "NPS-SDD 2019-20")},
        "2020-21": {"expm": (*_HY, "nominal", None)}},
    "Uganda": {
        w: {"nrrexp30": ("household", "month", "spatially adjusted", None),
            "cpexp30": ("household", "month", "real", base),
            "welfare": ("per adult equivalent", "month", "real", base)}
        for w, base in (("2013-14", "2005/06"), ("2019-20", "2009/10"))},
}


@pytest.mark.parametrize("country", STAGE2)
def test_stage2_totals_conventions(country):
    got = {}
    for wave, path in _wave_modules(country).items():
        for name, spec in _specs(path).items():
            K._check_series(spec["series"])     # every word is in the vocabularies
            got[wave if name == "_CONSUMPTION" else wave + name] = {
                v: tuple(c[1:]) for v, c in spec["series"].items() if c[0] == "total"}
    assert got == TOTALS[country]


@pytest.mark.parametrize("country", STAGE2)
def test_stage2_component_coverage(country):
    """A coordinated omission from the YAML and series spec must still fail."""
    for wave, path in _wave_modules(country).items():
        for name, spec in _specs(path).items():
            expected = {}
            if country == "Ethiopia":
                expected = {"food_cons_ann": "food", "nonfood_cons_ann": "nonfood",
                            "educ_cons_ann": "education"}
                if wave in ("2018-19", "2021-22"):
                    expected.update(fafh_cons_ann="food away from home", utilities_cons_ann="utilities")
            elif country == "Malawi":
                if wave == "2004-05":
                    expected = {"rexpfood": "food", "rexpnfd": "nonfood"}
                else:
                    expected = {"rexp_cat01": "food"}
                    if wave in ("2010-11", "2024-25"):
                        expected["exp_cat01"] = "food"
            elif country == "Tanzania":
                expected = {"foodIN": "food", "foodOUT": "food away from home"}
                if wave == "2019-20" or name == "_EXTENDED_CONSUMPTION":
                    expected.update(foodINR="food", foodOUTR="food away from home")
                else:
                    expected.update(rent_exp="rent", dur_exp="durables")
            assert {v: c[0] for v, c in spec["series"].items() if c[0] != "total"} == expected, (wave, name)


@pytest.mark.parametrize("country", STAGE2)
def test_stage2_block_names_the_specs_columns(country):
    """A wave's `consumption:` block reads exactly the columns its spec names."""
    blocks = {w: b["consumption"] for w, b in _wave_blocks(country) if "consumption" in b}
    modules = _wave_modules(country)
    assert modules and set(blocks) <= set(modules)
    for wave, block in blocks.items():
        spec = _specs(modules[wave])["_CONSUMPTION"]
        named = list(spec["series"])
        if spec.get("household_size"):
            named.append(spec["household_size"])
        assert block["myvars"] == {v: v for v in named}, wave


def _wave_blocks(country):
    for p in sorted((Path(countries_root()) / country).glob("*/_/data_info.yml")):
        yield p.parent.parent.name, yaml.safe_load(p.read_text())


def test_niger_ecvma_welfare_key_and_series():
    """2011 hid is implicit in welfare. In 2014 a two-part key merges families."""
    info = dict(_wave_blocks("Niger"))
    modules = _wave_modules("Niger")
    assert set(modules) == set(ECVMA)
    for wave, file in ECVMA.items():
        block, sample = info[wave]["consumption"], info[wave]["sample"]
        assert block["file"] == file
        base = "July/September" if wave == "2011-12" else None
        series = {
            "dtot": ("total", "household", "year", "temporally adjusted", base),
            "dalim": ("food", "household", "year", "temporally adjusted", base),
            "dnali": ("nonfood", "household", "year", None, None),
            "pcexp": ("total", "per capita", "year", _ST, base),
        }
        spec = _specs(modules[wave])["_CONSUMPTION"]
        assert spec == {"series": series, "household_size": "hhsize"}
        assert block["myvars"] == {v: v for v in [*series, "hhsize"]}
        if wave == "2011-12":
            assert sample["idxvars"]["i"] == "hid"
            assert block["idxvars"] == {"i": ["grappe", "menage", {"mapping": "welfare_hid"}]}
        else:
            source = sample["df_welfare"]
            assert isinstance(source["file"], list) and [
                list(entry) if isinstance(entry, dict) else entry
                for entry in source["file"]
            ] == [[file], [f"{Path(file).parent}/ECVMA2_MS00P1.dta"]]
            assert block["idxvars"] == {"i": source["idxvars"]["i"]}
            assert block["idxvars"]["i"] == ["GRAPPE", "MENAGE", "EXTENSION"]


def test_niger_welfare_hid_does_not_alias_invalid_pairs():
    fmt = ll.Country("Niger", preload_panel_ids=False)["2011-12"].formatting_functions["welfare_hid"]
    assert fmt(pd.Series({"grappe": 999, "menage": 7})) == "99907"
    for g, m in [(1, np.nan), (np.nan, 2), (1, 102), (1, 1.5), (1.5, 1)]:
        with pytest.raises(K.ConsumptionKeyError):
            fmt(pd.Series({"grappe": g, "menage": m}))


@pytest.mark.parametrize("country", EHCVM)
def test_ehcvm_waves_copy_samples_household_key(country):
    """Every held welfare file is wired, with `sample`'s own `i` spec."""
    root = Path(countries_root()) / country
    held = {p.relative_to(root).parts[0] for p in root.glob("*/Data*/**/ehcvm_welfare*.dta.dvc")}
    wired = set()
    for wave, info in _wave_blocks(country):
        block = info.get("consumption")
        if block is None:
            continue
        if country == "Niger" and wave in ECVMA:
            assert block["file"] == ECVMA[wave]
            continue
        wired.add(wave)
        cover = info["sample"]["df_cover"]
        assert block["idxvars"] == {"i": cover["idxvars"]["i"]}, wave
        assert block["myvars"] == {"dtot": "dtot", "dali": "dali", "dnal": "dnal",
                                   "hhsize": "hhsize"}
        files = block["file"] if isinstance(block["file"], list) else [block["file"]]
        covers = cover["file"] if isinstance(cover["file"], list) else [cover["file"]]
        assert len(files) == len(covers), wave
        for f, c in zip(files, covers):
            if isinstance(f, dict):
                (f, fo), = f.items()
                (c, co), = c.items()
                assert fo == co, wave
            assert "ehcvm_welfare" in f and Path(f).parent == Path(c).parent, wave
    assert wired == held


HOOK_IMPORT = "from lsms_library.consumption import ehcvm_welfare as consumption"


@pytest.mark.parametrize("country", EHCVM)
def test_ehcvm_hook_lives_in_each_wired_waves_mapping(country):
    """The hook is imported by each wired wave's `mapping.py`, never by the
    country module (`{name.lower()}.py`): a wave's formatting functions are its
    country's updated with its own `mapping.py`, so the hook resolves either
    way, but only the wave's placement keeps `melt_aggregates` out of the
    hashes of the waves that do not wire it (PR #2262 review, finding 4)."""
    root = Path(countries_root()) / country
    module = (root / "_" / f"{country.lower()}.py").read_text()
    assert "lsms_library.consumption" not in module
    for wave, info in _wave_blocks(country):
        mapping = root / wave / "_" / "mapping.py"
        src = mapping.read_text() if mapping.exists() else ""
        if country == "Niger" and wave in ECVMA:
            assert "consumption" in info and HOOK_IMPORT not in src
            assert "from lsms_library.consumption import melt_aggregates as _melt_aggregates" in src
            assert "return _melt_aggregates(df, **_CONSUMPTION)" in src
        elif "consumption" in info:
            assert HOOK_IMPORT in src, wave
        else:
            assert "lsms_library.consumption" not in src, wave
