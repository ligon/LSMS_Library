"""GH #1911: ``Feature`` refuses a table-gated kwarg or an invalid value up front.

``Feature.__call__`` forwards every kwarg the generated ``Country`` method's
signature names, and that signature is the same for every table.  The method
then refuses by table (``units=`` on ``shocks``) or by value
(``basis='bogus'``), and Feature's per-country ``except Exception`` used to
turn each refusal into "Failed to load" and an empty 0x0 frame: a caller error
read as absence (CLAUDE.md, GH #1546).  ``period=`` alone was refused up front
(GH #851); the fix generalises that pre-check.

What is pinned here, with no data read and no real Country built:

* **Parity** -- for each refusal, ``Feature`` raises the exception ``Country``
  raises: same type, same message, because both call
  ``country._check_table_kwargs`` (one rule, one place).
* **Up front** -- ``Feature`` refuses before constructing any country.
* **Accepted kwargs are still forwarded** to an accepting table, and an
  explicit default value is not a refusal on any table.
* **Unknown names** (outside the generated signature) are still ignored with a
  warning, as ``Feature.__call__`` documents.
"""
from __future__ import annotations

import inspect
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
import lsms_library.country  # noqa: F401  (bind the submodule)
import lsms_library.feature  # noqa: F401

C = sys.modules["lsms_library.country"]
F = sys.modules["lsms_library.feature"]

#: Tables the synthetic country declares (the food/roster-derived ones are
#: generated whatever the scheme says).
TABLES = ("shocks", "household_roster", "food_acquired", "sample")


@pytest.fixture
def country(monkeypatch):
    """A real ``Country`` subclass (so ``__getattr__`` hands out the REAL
    generated method), built without ``__init__`` and unable to read data."""

    class SyntheticCountry(C.Country):
        @property
        def data_scheme(self):
            return {t: {} for t in TABLES}

    def no_read(self, *args, **kwargs):
        raise AssertionError("the refusal fired only after a data read")

    monkeypatch.setattr(C.Country, "_aggregate_wave_data", no_read)
    c = object.__new__(SyntheticCountry)
    c.name = "Someland"
    return c


@pytest.fixture
def no_country(monkeypatch):
    """``Feature`` whose countries cannot be constructed: a refusal that
    reaches the loop fails the test instead of being swallowed."""
    built = []

    def refuse(name, **kwargs):
        built.append(name)
        raise AssertionError(f"Feature built {name} before refusing")

    monkeypatch.setattr(ll, "Country", refuse)

    def make(table):
        f = F.Feature(table)
        object.__setattr__(f, "_countries", ["Alpha", "Beta"])
        return f

    make.built = built
    return make


#: (table, kwargs, exception type) -- each a request no country can honour.
REFUSALS = [
    # table-gated names
    ("shocks", {"units": "kgs"}, TypeError),
    ("household_roster", {"units": "kgs"}, TypeError),
    ("food_expenditures", {"units": "kgs"}, TypeError),
    ("shocks", {"age_cuts": (0, 5, 15)}, TypeError),
    ("food_prices", {"age_cuts": (0, 5, 15)}, TypeError),
    ("shocks", {"basis": "total"}, TypeError),
    ("food_acquired", {"basis": "purchased"}, TypeError),
    ("shocks", {"valuation": "own_price"}, TypeError),
    ("food_quantities", {"valuation": "own_price"}, TypeError),
    ("food_prices", {"valuation": "purchase_gap_median"}, TypeError),  # GH #2147
    ("food_acquired", {"volume_as_mass": False}, TypeError),
    ("household_characteristics", {"volume_as_mass": False}, TypeError),
    ("food_prices", {"period": "day"}, TypeError),
    ("shocks", {"period": "day"}, TypeError),
    # invalid values of an accepted name
    ("food_prices", {"units": "bogus"}, ValueError),
    ("food_quantities", {"units": "kgprice"}, ValueError),
    ("household_characteristics", {"age_cuts": (5, 5)}, ValueError),
    ("household_characteristics", {"age_cuts": (0,)}, ValueError),
    ("household_characteristics", {"age_cuts": (float("nan"),)}, ValueError),
    ("food_expenditures", {"basis": "bogus"}, ValueError),
    ("food_expenditures", {"basis": "total", "valuation": "market"}, ValueError),
    ("food_expenditures", {"valuation": "own_price"}, ValueError),  # needs basis='total'
    # GH #2147: a mixed tuple under basis='purchased' names the non-purchase rung.
    ("food_expenditures", {"valuation": ("purchase_gap_median", "median_price")}, ValueError),
    ("food_expenditures", {"basis": "purchased",
                           "valuation": ("own_price", "purchase_gap_median")}, ValueError),
    ("food_expenditures", {"basis": "total", "valuation": ()}, ValueError),
    ("food_expenditures", {"period": "annual"}, ValueError),
    ("shocks", {"labels": 5}, TypeError),
    ("food_acquired", {"labels": {"j": 5}}, TypeError),
    # several at once: the generated method's order decides which is named
    ("shocks", {"units": "kgs", "labels": 5}, TypeError),
    ("shocks", {"volume_as_mass": False, "age_cuts": (0, 5)}, TypeError),
    ("food_expenditures", {"basis": "bogus", "units": "kgs"}, TypeError),
]


def _id(case):
    table, kwargs, _ = case
    return f"{table}-" + "-".join(f"{k}={v!r}" for k, v in kwargs.items())


def _raised(fn):
    with pytest.raises(Exception) as info:
        fn()
    return info.value


@pytest.mark.parametrize("case", REFUSALS, ids=[_id(c) for c in REFUSALS])
def test_feature_raises_what_country_raises(country, no_country, case):
    table, kwargs, exc_type = case
    expected = _raised(lambda: getattr(country, table)(**kwargs))
    assert type(expected) is exc_type, expected
    got = _raised(lambda: no_country(table)(currency=None, **kwargs))
    assert type(got) is type(expected)
    assert str(got) == str(expected)
    assert no_country.built == [], "a country was built before the refusal"


@pytest.mark.parametrize("case", REFUSALS[:4], ids=[_id(c) for c in REFUSALS[:4]])
def test_refused_once_with_no_failed_to_load(no_country, case):
    """One exception, not N "Failed to load" warnings and an empty frame."""
    table, kwargs, exc_type = case
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(exc_type):
            no_country(table)(currency=None, **kwargs)
    assert not [w for w in caught if "Failed to load" in str(w.message)]
    assert no_country.built == []


def test_the_issue_example_is_refused_with_countrys_message(no_country):
    with pytest.raises(TypeError, match=(
            r"shocks\(\) got an unexpected keyword argument 'units'; "
            r"only 'food_prices' and 'food_quantities' accept units\.")):
        no_country("shocks")(["Albania", "Malawi"], units="kgs")
    assert no_country.built == []


#: (table, gated kwargs, Feature's own kwargs) -- wrong on both counts.  The
#: generated method checks the gated kwargs BEFORE currency= / numeraire=, so
#: Feature must too, or the two front doors name different errors.
BOTH_WRONG = [
    ("food_expenditures", {"units": "kgs"}, {"currency": "bogus"}),
    ("food_expenditures", {"basis": "bogus"}, {"currency": "bogus"}),
    ("food_expenditures", {"units": "kgs"}, {"numeraire": "NOT-A-BASIS"}),
    ("food_acquired", {"volume_as_mass": False}, {"currency": "bogus"}),
]


@pytest.mark.parametrize("case", BOTH_WRONG,
                         ids=[f"{t}-{sorted(g)}-{sorted(o)}" for t, g, o in BOTH_WRONG])
def test_a_gated_refusal_outranks_currency_and_numeraire(country, no_country, case):
    table, gated, own = case
    expected = _raised(lambda: getattr(country, table)(**gated, **own))
    assert "currency" not in str(expected) and "numeraire" not in str(expected)
    feature_own = {"currency": None, **own}
    got = _raised(lambda: no_country(table)(**feature_own, **gated))
    assert type(got) is type(expected)
    assert str(got) == str(expected)
    assert no_country.built == []


def test_an_unknown_table_is_named_before_its_kwargs(no_country):
    """A typo is the more basic error: name it first (GH #1911 moved the
    kwarg refusal after this check; ``period=`` used to be refused first)."""
    f = F.Feature("food_expenditure")
    with pytest.raises(ValueError, match=(
            r"Unknown feature 'food_expenditure'.*Did you mean "
            r"'food_expenditures'\?")):
        f(period="annual")
    with pytest.raises(ValueError, match=r"Unknown feature 'food_expenditure'"):
        f(units="kgs", currency="bogus")
    assert no_country.built == []


# ---------------------------------------------------------------------------
# One-shot iterators: read up front AND by every country
# ---------------------------------------------------------------------------

def test_the_gate_materializes_one_shot_iterators_only():
    out = C._check_table_kwargs(
        "food_expenditures", basis="total",
        valuation=(r for r in ["own_price", "median_price"]))
    assert out["valuation"] == ("own_price", "median_price")
    out = C._check_table_kwargs("household_characteristics",
                                age_cuts=iter([5, 15, 60]))
    assert out["age_cuts"] == (5, 15, 60)
    # re-iterable values come back as given
    rungs, cuts = ["own_price"], [5, 15]
    out = C._check_table_kwargs("food_expenditures", basis="total", valuation=rungs)
    assert out["valuation"] is rungs
    assert C._check_table_kwargs("food_expenditures", basis="total",
                                 valuation="own_price")["valuation"] == "own_price"
    assert C._check_table_kwargs("household_characteristics",
                                 age_cuts=cuts)["age_cuts"] is cuts
    assert set(out) == set(F._TABLE_GATED_KWARGS)


def test_country_passes_the_materialized_valuation_downstream(country, monkeypatch):
    """The generated method reads ``valuation=`` in its up-front check, so the
    transform must get the materialized tuple, not the spent generator."""
    T = sys.modules["lsms_library.transformations"]
    FC = sys.modules["lsms_library._food_expenditure_coverage"]
    seen = {}

    class Stop(Exception):
        pass

    def transform(fa, **kwargs):
        seen.update(kwargs)
        raise Stop

    monkeypatch.setattr(T, "food_expenditures_from_acquired", transform)
    monkeypatch.setattr(FC, "_reviewed_sources", lambda *a, **k: {})
    monkeypatch.setattr(C.Country, "_aggregate_wave_data",
                        lambda self, waves, table, *a, **k:
                        pd.DataFrame({"Expenditure": [1.0]}))
    monkeypatch.setattr(C.Country, "_valuation_geo", lambda self, waves=None, rungs=None: None)
    with pytest.raises(Stop):
        country.food_expenditures(basis="total",
                                  valuation=(r for r in ["own_price"]))
    assert seen["valuation"] == ("own_price",)


# ---------------------------------------------------------------------------
# What must still pass through
# ---------------------------------------------------------------------------

class _Recorder:
    """A fake Country whose every table method accepts the generated
    signature and records what Feature forwarded to it."""

    calls: list = []

    def __init__(self, name, **kwargs):
        self.name = name

    def __getattr__(self, table):
        def method(waves=None, market=None, labels='Preferred', age_cuts=None,
                   units=None, volume_as_mass=True, currency=None, numeraire=None,
                   basis=None, valuation=None, period=None):
            type(self).calls.append((self.name, table, dict(
                labels=labels, age_cuts=age_cuts, units=units,
                volume_as_mass=volume_as_mass, basis=basis, valuation=valuation)))
            # Carry every level any table here requires (GH #1588's
            # required_index_levels: (t, v, i) / (t, v, i, j)), so a kept
            # frame is the evidence that the kwarg was forwarded.
            idx = pd.MultiIndex.from_tuples([("w1", "c1", "h1", "rice")],
                                            names=["t", "v", "i", "j"])
            return pd.DataFrame({"value": [1.0]}, index=idx)
        return method


@pytest.fixture
def recorder(monkeypatch):
    _Recorder.calls = []
    monkeypatch.setattr(ll, "Country", _Recorder)

    def run(table, **kwargs):
        f = F.Feature(table)
        object.__setattr__(f, "_countries", ["Alpha", "Beta"])
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = f(currency=None, **kwargs)
        return out, [str(w.message) for w in caught]
    return run


@pytest.mark.parametrize("table,kwargs", [
    ("food_prices", {"units": "unitvalue", "volume_as_mass": False}),
    ("food_quantities", {"units": "units"}),
    ("household_characteristics", {"age_cuts": (0, 5, 15)}),
    ("food_expenditures", {"basis": "total", "valuation": "own_price"}),
    ("food_expenditures", {"basis": "purchased"}),
    ("food_acquired", {"labels": "Aggregate"}),
    ("sample", {"labels": {"Rural": "Settlement"}}),
])
def test_an_accepted_kwarg_is_forwarded(recorder, table, kwargs):
    out, messages = recorder(table, **kwargs)
    assert len(out) == 2
    assert [c[0] for c in _Recorder.calls] == ["Alpha", "Beta"]
    for _, called_table, forwarded in _Recorder.calls:
        assert called_table == table
        for key, val in kwargs.items():
            assert forwarded[key] == val
    assert not [m for m in messages if "does not accept" in m or "Failed" in m]


def test_an_explicit_default_is_not_a_refusal(recorder):
    """``units=None`` / ``volume_as_mass=True`` on a refusing table is the
    default, which ``Country`` accepts; so must ``Feature``."""
    out, messages = recorder("shocks", units=None, age_cuts=None, basis=None,
                             valuation=None, period=None, volume_as_mass=True,
                             labels="Preferred")
    assert len(out) == 2
    assert not [m for m in messages if "Failed" in m]


@pytest.mark.parametrize("table,kwargs,key,expected", [
    ("food_expenditures",
     {"basis": "total", "valuation": (r for r in ["own_price", "median_price"])},
     "valuation", ("own_price", "median_price")),
    ("household_characteristics", {"age_cuts": iter([5, 15, 60])},
     "age_cuts", (5, 15, 60)),
], ids=["valuation-generator", "age_cuts-iterator"])
def test_a_one_shot_iterator_reaches_every_country_whole(recorder, table, kwargs,
                                                          key, expected):
    """Feature reads the kwarg up front and then hands it to every country; a
    generator passed through as-is would arrive spent (GH #1911 review)."""
    out, messages = recorder(table, **kwargs)
    assert len(out) == 2
    assert [c[2][key] for c in _Recorder.calls] == [expected, expected]
    assert not [m for m in messages if "Failed" in m]


def test_an_unknown_name_is_still_ignored_with_a_warning(recorder):
    out, messages = recorder("shocks", foo=1)
    assert len(out) == 2
    assert [c[0] for c in _Recorder.calls] == ["Alpha", "Beta"]
    ignored = [m for m in messages if "does not accept 'foo'" in m]
    assert len(ignored) == 2, messages


# ---------------------------------------------------------------------------
# One rule, one place
# ---------------------------------------------------------------------------

def test_the_gate_describes_the_generated_method(country):
    """Every name the gate checks is a parameter of the generated method,
    with the same default -- so Feature's up-front check and Country's own
    refusal cannot describe different signatures."""
    gate = inspect.signature(C._check_table_kwargs).parameters
    method = inspect.signature(country.shocks).parameters
    checked = [n for n in gate if n != "name"]
    assert checked, "the gate checks nothing"
    for n in checked:
        assert n in method, n
        assert gate[n].default == method[n].default, n
    assert set(checked) == set(F._TABLE_GATED_KWARGS)


def test_feature_holds_no_table_list_of_its_own():
    """The table names a gated kwarg is accepted by live in country.py (and
    recall.PERIOD_TABLES); feature.py must not grow a second copy."""
    src = inspect.getsource(F)
    for needle in ("only 'food_prices' and 'food_quantities'",
                   "only 'food_expenditures' accepts",
                   "roster-derived tables"):
        assert needle not in src, needle
