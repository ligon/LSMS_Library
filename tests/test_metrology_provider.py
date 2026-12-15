"""A Feature can bind once to a provider without touching country assembly."""
from unittest.mock import Mock

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

import lsms_library as ll
import lsms_library.feature as feature


class Table:
    """A minimal provider table with two visits and an unpriced item."""

    countries = ("A", "B")
    columns = ("price", "fit_id")
    description = "Prices by visit"

    def __init__(self, fit_id):
        self.fit_id = fit_id
        self.calls = []
        index = pd.MultiIndex.from_tuples(
            [("B", "t2", 1), ("A", "t1", 2), ("A", "t1", 1)],
            names=["country", "t", "visit"],
        )
        self.rows = pd.DataFrame({"price": [4., None, 5.], "fit_id": fit_id}, index=index)

    def read(self, *, countries=None, currency="index", waves=None):
        self.calls.append((countries, currency, waves))
        rows = self.rows
        for level, labels in (("country", countries), ("t", waves)):
            if labels is not None:
                rows = rows[rows.index.get_level_values(level).isin(labels)]
        return rows.copy()


@pytest.fixture
def provider(monkeypatch):
    # Some assembly errors are caught and downgraded to warnings. Also check
    # the call count so an accidental trip through those paths cannot pass.
    forbidden = Mock(side_effect=AssertionError("ordinary dispatch attempted"))
    monkeypatch.setattr(ll, "Country", forbidden)
    for name in ("_discover_countries_for_table", "_load_global_columns",
                 "_canonical_index_levels", "_harmonize_country_frame",
                 "_check_table_kwargs", "is_monetary_table"):
        monkeypatch.setattr(feature, name, forbidden)
    source = Mock()
    source.bind.return_value = Table("first")
    yield source
    forbidden.assert_not_called()


def test_bound_feature_reads_metadata_locally_and_stays_pinned(provider):
    table = provider.bind.return_value
    first = ll.Feature("prices", provider=provider)
    first.countries.clear()
    first.columns.clear()
    assert first.countries == ["A", "B"]
    assert first.columns == ["price", "fit_id"]
    assert first.__doc__ == table.description
    assert "first" in repr(first)
    assert not table.calls
    provider.bind.assert_called_once_with("prices")

    other = provider.bind.return_value = Table("second")
    second = ll.Feature("prices", provider=provider)
    assert_frame_equal(first(), table.rows)
    assert_frame_equal(second(), other.rows)
    assert_frame_equal(first(["A"], waves=["t1"], currency="column"), table.rows.iloc[1:])
    assert_frame_equal(first([]), table.rows.iloc[:0])
    assert provider.bind.call_count == 2
    assert table.calls == [(None, "index", None), (["A"], "column", ["t1"]), ([], "index", None)]


def test_provider_is_keyword_only_and_never_rebound_at_call_time(provider):
    with pytest.raises(TypeError):
        ll.Feature("prices", False, provider)
    with pytest.raises(TypeError, match="trust_cache"):
        ll.Feature("prices", trust_cache=True, provider=provider)
    with pytest.raises(TypeError, match="provider"):
        ll.Feature("food_prices")(provider=provider)
    bound = ll.Feature("prices", provider=provider)
    for key, value in (("trust_cache", True), ("numeraire", "FX"), ("provider", provider),
                       ("units", "kgvalue"), ("wave", ["t1"])):
        with pytest.raises(TypeError, match=key):
            bound(**{key: value})
    assert not provider.bind.return_value.calls
    provider.bind.assert_called_once_with("prices")


def test_provider_failures_propagate(provider):
    table = provider.bind.return_value
    table.read = Mock(side_effect=OSError("missing fit"))
    with pytest.raises(OSError, match="missing fit"):
        ll.Feature("prices", provider=provider)()
    provider.bind.return_value = None
    with pytest.raises(ValueError, match="did not bind"):
        ll.Feature("prices", provider=provider)
    provider.bind.side_effect = KeyError("missing table")
    with pytest.raises(KeyError, match="missing table"):
        ll.Feature("prices", provider=provider)


def test_unbound_feature_still_combines_repeated_visits(monkeypatch):
    class SyntheticCountry:
        def __init__(self, name, **kwargs):
            self.name = name

        def food_acquired(self, **kwargs):
            return (pd.DataFrame(dict(visit=[1, 2], Quantity=[1, 2], Expenditure=[10, 20]))
                    .assign(t="t1", v="v1", i="h1", j="grain", u="kg", s="purchased")
                    .set_index(["t", "v", "i", "j", "u", "s", "visit"]))

    monkeypatch.setattr(ll, "Country", SyntheticCountry)
    monkeypatch.setattr(feature, "_discover_countries_for_table", lambda name: ["A"])
    ordinary = ll.Feature("food_acquired")
    assert repr(ordinary) == "Feature('food_acquired')"
    with pytest.warns(UserWarning, match="dropping extra index.*visit"):
        result = ordinary(currency=None)
    assert "visit" not in result.index.names
    assert result.Quantity.tolist() == [3]
    assert result.Expenditure.tolist() == [30]
