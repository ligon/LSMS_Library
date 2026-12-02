"""GH #1909: ``market=`` on a cluster-grain table keeps ``v``.

``Country._add_market_index`` used to drop ``v`` from every frame ("m
supersedes it").  On a household table ``i`` survives, so the index stays
unique.  On a table whose unit IS the cluster -- indexed by ``v`` with no
``i``: ``cluster_features (t, v)``, ``community_prices (t, v, j, u, variety,
visit, obs)``, Tanzania ``community_cluster_xwalk (t, v)`` -- dropping ``v``
left no unit identifier.  Measured at ``3364ad412``:

* ``sample()`` lacks the market column -> a silently non-unique ``(t, m)``
  index (Albania ``cluster_features(market='Region')``: 1,735 of 1,827 rows
  duplicated; Benin ``community_prices``: 193,604 of 222,296);
* ``sample()`` carries it -> the household merge ``left_on=['i', 't']`` raised
  ``KeyError: 'i'`` (Albania/Benin ``market='Rural'``, Malawi ``Region``).

A cluster-grain frame now keeps ``v``, gains ``m`` beside it, and takes its
label from ``cluster_features`` on ``(t, v)`` alone; ``sample()`` is never
consulted.  ``Feature`` keeps ``v`` in the canonical list for such a table.

Source-free: the real methods are borrowed onto a stub, as in
``test_add_market_index_keeps_unlabelled.py``; the ``Feature`` tests reuse
the provider harness of ``test_feature_required_index.py``.
"""
import warnings

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

import lsms_library as ll
from lsms_library.country import Country
from lsms_library.feature import Feature
from lsms_library.null_index_audit import (NullIndexKeyError,
                                           NullIndexKeyWarning,
                                           _clear_null_index_reports,
                                           null_index_reports)


class _ClusterStub:
    """What ``_add_market_index`` reads, and a counter on ``sample()``."""
    name = "Clusterland"
    data_scheme = {"sample": {}, "cluster_features": {}, "community_prices": {}}
    _add_market_index = Country._add_market_index
    _report_unlabelled_markets = Country._report_unlabelled_markets

    def __init__(self, lookup, *, sample=None):
        self._lookup = lookup
        self._sample = sample
        self.sample_calls = 0
        self.lookup_calls = 0

    def sample(self):
        self.sample_calls += 1
        if isinstance(self._sample, Exception):
            raise self._sample
        return self._sample

    def _join_v_from_sample(self, df):  # pragma: no cover - must not be reached
        raise AssertionError("a cluster-grain frame already carries v")

    def _market_lookup(self, column="Region"):
        self.lookup_calls += 1
        return self._lookup.copy()


def _lookup():
    # _market_lookup's contract: columns t, v, m (null labels already removed).
    # Raw ids as cluster_features serves them; '12' and '7' deliberately differ
    # in spelling from the community frame below ('12.0', '007').
    return pd.DataFrame({"t": ["2000", "2000", "2000", "2001"],
                         "v": ["7", "12", "c3", "7"],
                         "m": ["North", "South", "East", "West"]})


def _sample_with(column="Region"):
    """A ``sample()`` that CARRIES the market column -- the KeyError branch."""
    idx = pd.MultiIndex.from_tuples([("h1", "2000"), ("h2", "2000")],
                                    names=["i", "t"])
    return pd.DataFrame({"v": ["007", "12.0"], column: ["Wrong", "Wrong"]},
                        index=idx)


def _cluster_features():
    """(t, v): two waves, one cluster (``'007'``) in both."""
    idx = pd.MultiIndex.from_tuples(
        [("2000", "007"), ("2000", "12.0"), ("2000", "c3"), ("2001", "007")],
        names=["t", "v"])
    out = pd.DataFrame({"Region": ["North", "South", "East", "West"],
                        "Rural": ["Rural", "Urban", "Rural", "Rural"]}, index=idx)
    out.attrs = {"id_converted": True, "example": {"keep": [1]}}
    return out


def _community_prices():
    """(t, v, j, u, variety, visit, obs): several rows per cluster."""
    rows = []
    for t, v in [("2000", "007"), ("2000", "12.0"), ("2001", "007")]:
        for j in ("maize", "rice"):
            for obs in (1, 2):
                rows.append((t, v, j, "Kg", "unknown_variety", "1", obs))
    idx = pd.MultiIndex.from_tuples(
        rows, names=["t", "v", "j", "u", "variety", "visit", "obs"])
    out = pd.DataFrame({"Price": [float(k) for k in range(len(rows))]}, index=idx)
    out.attrs = {"id_converted": True}
    return out


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    _clear_null_index_reports()
    yield
    _clear_null_index_reports()


def _run(stub, df, column="Region", table="cluster_features"):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = stub._add_market_index(df, column=column, table=table)
    return out, [w for w in caught if issubclass(w.category, NullIndexKeyWarning)]


# ---------------------------------------------------------------------------
# Country._add_market_index on a cluster-grain frame
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("sample", [None, "carries"], ids=["sample-lacks", "sample-carries"])
def test_cluster_features_keeps_v_and_adds_m_beside_it(sample):
    stub = _ClusterStub(_lookup(), sample=_sample_with() if sample else None)
    df = _cluster_features()
    out, warned = _run(stub, df)
    assert list(out.index.names) == ["t", "v", "m"]
    assert out.index.is_unique
    assert len(out) == len(df)
    # The served (t, v) and every column are untouched: '007' is not '7'.
    assert_frame_equal(out.droplevel("m"), df, check_exact=True)
    m = out.index.to_frame(index=False).set_index(["t", "v"])["m"]
    assert m.to_dict() == {("2000", "007"): "North", ("2000", "12.0"): "South",
                           ("2000", "c3"): "East", ("2001", "007"): "West"}
    assert not warned
    # The same m dtype the household path serves (object, NA as pd.NA).
    assert out.index.get_level_values("m").dtype == object
    # Cluster grain: the label comes from cluster_features alone.
    assert stub.sample_calls == 0
    assert stub.lookup_calls == 1
    assert out.attrs == df.attrs


@pytest.mark.parametrize("column", ["Region", "Rural"])
def test_sample_carrying_the_column_no_longer_raises_keyerror_i(column):
    """Base 3364ad412: ``KeyError: 'i'`` from ``left_on=['i', 't']``."""
    stub = _ClusterStub(_lookup(), sample=_sample_with(column))
    out, _ = _run(stub, _cluster_features(), column=column)
    assert list(out.index.names) == ["t", "v", "m"]
    # Never the household label the sample stub carries.
    assert "Wrong" not in set(out.index.get_level_values("m"))
    assert stub.sample_calls == 0


def test_unreadable_sample_is_irrelevant_to_a_cluster_frame():
    stub = _ClusterStub(_lookup(), sample=FileNotFoundError("gone"))
    with warnings.catch_warnings():
        warnings.simplefilter("error")      # no SampleUnavailableWarning either
        out = stub._add_market_index(_cluster_features(), column="Region",
                                     table="cluster_features")
    assert out.index.get_level_values("m").notna().all()
    assert stub.sample_calls == 0


@pytest.mark.parametrize("sample", [None, "carries"], ids=["sample-lacks", "sample-carries"])
def test_community_prices_keeps_v_and_stays_unique(sample):
    stub = _ClusterStub(_lookup(), sample=_sample_with() if sample else None)
    df = _community_prices()
    out, warned = _run(stub, df, table="community_prices")
    assert list(out.index.names) == ["t", "v", "m", "j", "u", "variety", "visit", "obs"]
    assert out.index.is_unique
    assert len(out) == len(df)
    assert_frame_equal(out.droplevel("m"), df, check_exact=True)
    pairs = out.index.to_frame(index=False)[["t", "v", "m"]].drop_duplicates()
    assert sorted(map(tuple, pairs.to_numpy())) == [
        ("2000", "007", "North"), ("2000", "12.0", "South"), ("2001", "007", "West")]
    assert not warned and stub.sample_calls == 0


def test_m_is_a_function_of_t_and_v_not_v_alone():
    """Cluster '007' is North in 2000 and West in 2001: the lookup keys on t."""
    out, _ = _run(_ClusterStub(_lookup()), _cluster_features())
    m = out.index.to_frame(index=False)
    assert m.loc[m["t"] == "2000"].set_index("v").loc["007", "m"] == "North"
    assert m.loc[m["t"] == "2001"].set_index("v").loc["007", "m"] == "West"


def test_an_unlabelled_cluster_is_kept_with_m_na_and_reported():
    lookup = _lookup()
    lookup = lookup[lookup["v"] != "c3"]          # c3 has no cluster_features label
    out, warned = _run(_ClusterStub(lookup), _cluster_features())
    assert len(out) == 4 and out.index.is_unique
    m = out.index.to_frame(index=False).set_index(["t", "v"])["m"]
    assert pd.isna(m.loc[("2000", "c3")])
    assert len(warned) == 1
    msg = str(warned[0].message)
    assert "1 of 4 row(s)" in msg
    # The message names the one source this branch reads, and no household fix.
    assert "never from sample()" in msg
    assert "in sample() or in" not in msg and "households" not in msg
    assert "2000: 1 row(s)" in msg and "household(s)" not in msg
    (rep,) = null_index_reports(country="Clusterland", table="cluster_features")
    assert rep["site"] == "market-index"
    (finding,) = rep["findings"]
    assert finding["n_nan"] == 1 and finding["households"] is None


def test_strict_lever_still_applies(monkeypatch):
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    lookup = _lookup()
    lookup = lookup[lookup["v"] != "c3"]
    with pytest.raises(NullIndexKeyError):
        _ClusterStub(lookup)._add_market_index(_cluster_features(), column="Region",
                                               table="cluster_features")


def test_equivalent_lookup_spellings_do_not_multiply_rows():
    """Two raw ids that normalise to one key with ONE label are one match."""
    lookup = pd.concat([_lookup(), pd.DataFrame(
        {"t": ["2000"], "v": ["007"], "m": ["North"]})], ignore_index=True)
    out, _ = _run(_ClusterStub(lookup), _cluster_features())
    assert len(out) == 4 and out.index.is_unique


def test_conflicting_lookup_spellings_refuse_rather_than_choose():
    """The frame's '007' has no exact match, and its spelling-insensitive key
    '7' is labelled two ways ('7' North, '0007' Elsewhere): core never selects
    between them (CLAUDE.md "Grain Collapse")."""
    lookup = pd.concat([_lookup(), pd.DataFrame(
        {"t": ["2000"], "v": ["0007"], "m": ["Elsewhere"]})], ignore_index=True)
    with pytest.raises(pd.errors.MergeError, match="ignoring spelling"):
        _run(_ClusterStub(lookup), _cluster_features())


def _with_rows(lookup, rows):
    return pd.concat([lookup, pd.DataFrame(rows, columns=["t", "v", "m"])],
                     ignore_index=True)


def test_a_clash_outside_the_frame_does_not_raise():
    """'0101' and '101' are two clusters of the country that share a
    spelling-insensitive key and differ in label.  No row of this frame
    carries either, so this call has nothing to refuse (review of #1909)."""
    lookup = _with_rows(_lookup(), [("2000", "0101", "A"), ("2000", "101", "B")])
    out, warned = _run(_ClusterStub(lookup), _cluster_features())
    m = out.index.to_frame(index=False).set_index(["t", "v"])["m"]
    assert m.to_dict() == {("2000", "007"): "North", ("2000", "12.0"): "South",
                           ("2000", "c3"): "East", ("2001", "007"): "West"}
    assert not warned


def test_an_exact_id_wins_over_a_spelling_match():
    """Both '0101' and '101' are in the frame and in cluster_features: each
    takes its own label, and their shared key is never consulted."""
    lookup = _with_rows(_lookup(), [("2000", "0101", "A"), ("2000", "101", "B")])
    idx = pd.MultiIndex.from_tuples([("2000", "0101"), ("2000", "101"), ("2000", "007")],
                                    names=["t", "v"])
    df = pd.DataFrame({"x": [1.0, 2.0, 3.0]}, index=idx)
    out, _ = _run(_ClusterStub(lookup), df)
    m = out.index.to_frame(index=False).set_index("v")["m"]
    assert m.to_dict() == {"0101": "A", "101": "B", "007": "North"}
    assert_frame_equal(out.droplevel("m"), df, check_exact=True)


def test_a_clash_inside_the_frame_still_raises():
    """'00101' matches neither id exactly and its key '101' has two labels."""
    lookup = _with_rows(_lookup(), [("2000", "0101", "A"), ("2000", "101", "B")])
    idx = pd.MultiIndex.from_tuples([("2000", "00101"), ("2000", "007")], names=["t", "v"])
    df = pd.DataFrame({"x": [1.0, 2.0]}, index=idx)
    with pytest.raises(pd.errors.MergeError, match="1 \\(t, v\\) key"):
        _run(_ClusterStub(lookup), df)


def test_the_same_key_in_another_wave_is_not_a_clash():
    """A key is (t, v): '0101' in 2000 and '101' in 2001 do not collide."""
    lookup = _with_rows(_lookup(), [("2000", "0101", "A"), ("2001", "101", "B")])
    idx = pd.MultiIndex.from_tuples([("2000", "00101"), ("2001", "00101")],
                                    names=["t", "v"])
    df = pd.DataFrame({"x": [1.0, 2.0]}, index=idx)
    out, _ = _run(_ClusterStub(lookup), df)
    assert list(out.index.get_level_values("m")) == ["A", "B"]


def test_decimals_and_large_ids_keep_their_identity():
    """No float round trip: '12.5' is not cluster 12, and 2**53 + 1 is not
    2**53.  Both stay unlabelled (and reported) instead of borrowing a label."""
    lookup = _with_rows(_lookup(), [("2000", "9007199254740992", "Big")])
    idx = pd.MultiIndex.from_tuples(
        [("2000", "12.5"), ("2000", "9007199254740993"), ("2000", "12.0")],
        names=["t", "v"])
    df = pd.DataFrame({"x": [1.0, 2.0, 3.0]}, index=idx)
    out, warned = _run(_ClusterStub(lookup), df)
    m = out.index.to_frame(index=False).set_index("v")["m"]
    assert pd.isna(m["12.5"]) and pd.isna(m["9007199254740993"])
    assert m["12.0"] == "South"                   # a trailing .0 is a spelling
    assert len(warned) == 1 and "2 of 3 row(s)" in str(warned[0].message)


@pytest.mark.parametrize("v_as_column", [False, True])
def test_a_frame_with_neither_i_nor_v_level_is_refused_by_name(v_as_column):
    """Before: a bare ``KeyError: 'i'`` from the household merge when
    ``sample()`` carried the column (review of #1909)."""
    idx = pd.MultiIndex.from_tuples([("2000", "maize"), ("2000", "rice")],
                                    names=["t", "j"])
    df = pd.DataFrame({"Price": [1.0, 2.0]}, index=idx)
    if v_as_column:
        df["v"] = ["007", "12.0"]
    stub = _ClusterStub(_lookup(), sample=_sample_with())
    with pytest.raises(ValueError,
                       match=r"needs a household \(i\) or cluster \(v\) index level.*"
                             r"fixture_prices has neither"):
        stub._add_market_index(df, column="Region", table="fixture_prices")
    assert stub.sample_calls == 0 and stub.lookup_calls == 0


def test_household_frame_still_drops_v_and_puts_m_after_t():
    """Unchanged: a frame with ``i`` keeps the household behaviour."""
    idx = pd.MultiIndex.from_tuples([("2000", "007", "h1"), ("2000", "12.0", "h2")],
                                    names=["t", "v", "i"])
    df = pd.DataFrame({"x": [1.0, 2.0]}, index=idx)
    stub = _ClusterStub(_lookup(), sample=_sample_with())
    out, _ = _run(stub, df, table="household_roster")
    assert list(out.index.names) == ["t", "m", "i"]
    assert stub.sample_calls == 1
    assert set(out.index.get_level_values("m")) == {"Wrong"}   # household label wins


# ---------------------------------------------------------------------------
# Feature: the canonical list keeps v for a cluster-grain table
# ---------------------------------------------------------------------------

@pytest.fixture
def assemble(monkeypatch):
    def run(table, providers, **kwargs):
        class Provider:
            def __init__(self, name, trust_cache=False):
                self.name = name

            def load(self, market=None, currency=None):
                frame = providers[self.name]
                if market is None:
                    return frame
                stub = _ClusterStub(_lookup())
                return stub._add_market_index(frame, column=market, table=table)

        setattr(Provider, table, Provider.load)
        monkeypatch.setattr(ll, "Country", Provider)
        feature = Feature(table)
        feature._countries = list(providers)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = feature(list(providers), currency=None, **kwargs)
        return out, [str(w.message) for w in caught]
    return run


def test_feature_cluster_features_market_keeps_v(assemble):
    providers = {"A": _cluster_features(), "B": _cluster_features()}
    out, messages = assemble("cluster_features", providers, market="Region")
    assert list(out.index.names) == ["country", "t", "v", "m"]
    assert out.index.is_unique
    assert len(out) == 8
    assert not [m for m in messages if "dropping extra index level" in m]
    assert_frame_equal(out.xs("A", level="country").droplevel("m"),
                       providers["A"], check_exact=True)


def test_feature_community_prices_market_keeps_v(assemble):
    providers = {"A": _community_prices()}
    out, messages = assemble("community_prices", providers, market="Region")
    # m right after v, as Country serves it (review of #1909).
    assert list(out.index.names) == ["country", "t", "v", "m", "j", "u", "variety",
                                     "visit", "obs"]
    assert out.index.is_unique
    assert len(out) == len(providers["A"])
    assert not [m for m in messages if "dropping extra index level" in m]
    country = _ClusterStub(_lookup())._add_market_index(
        providers["A"], column="Region", table="community_prices")
    assert_frame_equal(out.xs("A", level="country"), country, check_exact=True)


def test_feature_household_order_is_unchanged(assemble):
    """Household tables keep Feature's appended m."""
    from lsms_library.feature import _with_market_level
    assert _with_market_level(["t", "i", "pid"], False) == ["t", "i", "pid", "m"]
    assert _with_market_level(["t", "v", "j"], True) == ["t", "v", "m", "j"]


def _household_cluster_features():
    idx = pd.MultiIndex.from_tuples([("2000", "007", "h1"), ("2000", "12.0", "h2")],
                                    names=["t", "v", "i"])
    return pd.DataFrame({"Region": ["North", "South"]}, index=idx)


def test_feature_refuses_a_frame_whose_grain_disagrees_with_the_declaration(monkeypatch):
    """Feature reads the grain from data_info.yml once; Country decides per
    frame.  A country serving cluster_features at household grain is dropped
    with a warning that says so, not left to the kept-shape vote."""
    def load(self, market=None, currency=None):
        frame = providers[self.name]
        if market is None:
            return frame
        stub = _ClusterStub(_lookup(), sample=_sample_with())
        return stub._add_market_index(frame, column=market, table="cluster_features")

    providers = {"Good": _cluster_features(), "Odd": _household_cluster_features()}

    class Provider:
        def __init__(self, name, trust_cache=False):
            self.name = name
        cluster_features = load

    monkeypatch.setattr(ll, "Country", Provider)
    feature = Feature("cluster_features")
    feature._countries = list(providers)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = feature(list(providers), currency=None, market="Region")
    messages = [str(w.message) for w in caught]
    assert set(out.index.get_level_values("country")) == {"Good"}
    assert list(out.index.names) == ["country", "t", "v", "m"]
    (msg,) = [m for m in messages if "Odd" in m]
    assert "Failed to load cluster_features for Odd" in msg
    assert "at household grain" in msg and "cluster-grain" in msg


def test_feature_refuses_a_cluster_frame_for_a_household_table(monkeypatch):
    """The reverse: household_characteristics is declared (t, v, i, m)."""
    def load(self, market=None, currency=None, age_cuts=None):
        frame = providers[self.name]
        stub = _ClusterStub(_lookup(), sample=_sample_with())
        return stub._add_market_index(frame, column=market,
                                      table="household_characteristics")

    providers = {"Odd": _cluster_features()}

    class Provider:
        def __init__(self, name, trust_cache=False):
            self.name = name
        household_characteristics = load

    monkeypatch.setattr(ll, "Country", Provider)
    feature = Feature("household_characteristics")
    feature._countries = list(providers)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = feature(list(providers), currency=None, market="Region")
    assert out.empty
    assert any("at cluster grain" in str(w.message) and "household-grain" in str(w.message)
               for w in caught)


def test_feature_without_market_is_unchanged(assemble):
    providers = {"A": _cluster_features()}
    out, _ = assemble("cluster_features", providers)
    assert list(out.index.names) == ["country", "t", "v"]
    assert len(out) == 4
