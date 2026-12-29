"""GH #2591. A place of residence belongs to one household and interview."""
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import Country
from lsms_library.null_index_audit import (
    NullIndexKeyError, NullIndexKeyWarning, _clear_null_index_reports, null_index_reports,
)


class Interviews:
    """Invented data. One household moves, then has only an old address."""
    name = "Tanzania"
    data_scheme = {"sample": {}, "cluster_features": {}, "household_residence": {}}
    _add_market_index = Country._add_market_index
    _report_unlabelled_markets = Country._report_unlabelled_markets

    def __init__(self):
        self.calls = []
        self.cover = pd.DataFrame(
            [("a", "2008-09", "old")], columns=["i", "t", "v"]).set_index(["i", "t"])
        self.clusters = pd.DataFrame(
            [("2008-09", "old", "West", "Centre")],
            columns=["t", "v", "Region", "District"]).set_index(["t", "v"])
        self.homes = pd.DataFrame([
            ("2010-11", "b", "East", "Port"),
            ("2010-11", "a", "North/West", "Port"),
            ("2019-20", "a", pd.NA, pd.NA),
            ("2019-20", "b", "South", " "),
            ("2019-20", "c", pd.NA, "Hill"),
        ], columns=["t", "i", "ResidenceRegion", "ResidenceDistrict"]).set_index(["t", "i"])

    def sample(self, *, waves):
        self.calls.append(("sample", waves))
        return self.cover

    def cluster_features(self, *, waves):
        self.calls.append(("cluster_features", waves))
        return self.clusters

    def household_residence(self, *, waves):
        self.calls.append(("household_residence", waves))
        return self.homes.loc[self.homes.index.get_level_values("t").isin(waves)]

    def _market_lookup(self, column):
        raise KeyError(f"{column} not in cluster_features columns")


def purchases():
    data = pd.DataFrame([
        ("2010-11", pd.NA, "a", "rice"), ("2008-09", "old", "a", "rice"),
        ("2019-20", "old", "a", "beans"), ("2010-11", "old", "b", "rice"),
        ("2019-20", "old", "b", "rice"), ("2019-20", "old", "c", "rice"),
        ("2019-20", "old", "absent", "rice"), ("2019-20", "old", "a", "rice"),
    ], columns=["t", "v", "i", "j"]).set_index(["t", "v", "i", "j"])
    data["Expenditure"] = pd.array([1, 2, 3, 4, pd.NA, 6, 7, 8], dtype="Float64")
    data.attrs = {"id_converted": True, "detail": {"units": ["local"]}}
    return data


@pytest.fixture
def interviews(monkeypatch):
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    _clear_null_index_reports()
    yield Interviews()
    _clear_null_index_reports()


@pytest.mark.parametrize("market,expected,missing,households", [
    ("ResidenceRegion", ["North/West", "West", "-", "East", "South", "-", "-", "-"], 4, 3),
    ("ResidenceDistrict", ["North/West / Port", "West / Centre", "-", "East / Port",
                           "-", "-", "-", "-"], 5, 4),
])
def test_tall_rows_keep_their_order_and_unknown_places(interviews, market, expected,
                                                       missing, households):
    data = purchases()
    before = data.copy(deep=True)
    with pytest.warns(NullIndexKeyWarning, match="household_residence") as caught:
        out = interviews._add_market_index(data, market, table="food_expenditures")
    assert len(caught) == 1 and "KEPT with m=NA" in str(caught[0].message)
    assert out.index.names == ["t", "m", "i", "j"]
    assert out.index.get_level_values("m").fillna("-").tolist() == expected
    pd.testing.assert_frame_equal(out.droplevel("m"), before.droplevel("v"), check_exact=True)
    pd.testing.assert_frame_equal(data, before, check_exact=True)
    assert out.attrs == data.attrs == before.attrs
    assert interviews.calls == [("sample", ["2008-09"]), ("cluster_features", ["2008-09"]),
                                ("household_residence", ["2010-11", "2019-20"])]
    report, = null_index_reports(country="Tanzania", table="food_expenditures")
    assert report["site"] == "market-index" and report["column"] == market
    assert report["findings"] == [{"level": "m", "n_nan": missing,
                                   "waves": {"2019-20": missing},
                                   "households": {"2019-20": households}}]


def test_entirely_unlabelled_slice_without_clusters_and_strict_mode(interviews, monkeypatch):
    rows = purchases().iloc[[2, 6, 7]].droplevel("v")
    with pytest.warns(NullIndexKeyWarning, match="3 of 3"):
        out = interviews._add_market_index(rows, "ResidenceRegion")
    assert out.index.get_level_values("m").isna().all()
    pd.testing.assert_frame_equal(out.droplevel("m"), rows)
    assert out.attrs == rows.attrs and interviews.calls == [("household_residence", ["2019-20"])]
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    with pytest.raises(NullIndexKeyError, match="household_residence"):
        interviews._add_market_index(rows, "ResidenceDistrict")


def test_feature_keeps_a_wholly_unnamed_market_level(interviews, monkeypatch):
    rows = purchases().iloc[[2, 6, 7]]

    class Provider:
        def __init__(self, name, trust_cache=False):
            self.name = name

        def food_expenditures(self, market=None, currency=None):
            return interviews._add_market_index(rows, market, table="food_expenditures")

    monkeypatch.setattr(ll, "Country", Provider)
    food = ll.Feature("food_expenditures")
    food._countries = ["Tanzania"]
    with pytest.warns(NullIndexKeyWarning, match="3 of 3"):
        result = food(["Tanzania"], market="ResidenceRegion", currency=None)
    assert result.index.get_level_values("m").isna().all()
    actual = result.xs("Tanzania", level="country").droplevel("m")
    pd.testing.assert_frame_equal(actual, rows.droplevel("v"))


def test_sources_are_not_read_again_when_they_are_the_table(interviews):
    first = interviews._add_market_index(interviews.cover, "ResidenceDistrict", table="sample")
    assert first.index.names == ["i", "t", "m"] and "v" not in first
    assert first.index.get_level_values("m").tolist() == ["West / Centre"]
    assert interviews.calls == [("cluster_features", ["2008-09"])]
    interviews.calls.clear()
    current = interviews._add_market_index(interviews.homes.iloc[:2], "ResidenceRegion",
                                           table="household_residence")
    assert current.index.get_level_values("m").tolist() == ["East", "North/West"]
    assert not interviews.calls


@pytest.mark.parametrize("source", ["cover", "clusters", "homes"])
def test_nonunique_lookup_refuses_to_choose_or_multiply_rows(interviews, source):
    data = getattr(interviews, source)
    setattr(interviews, source, pd.concat([data, data.iloc[:1]]))
    with pytest.raises(pd.errors.MergeError):
        interviews._add_market_index(purchases(), "ResidenceRegion")


def test_a_source_failure_cannot_become_a_cluster_label(interviews, monkeypatch):
    def unavailable(*, waves):
        raise FileNotFoundError("unavailable residence source")

    monkeypatch.setattr(interviews, "household_residence", unavailable)
    with pytest.raises(FileNotFoundError, match="unavailable residence source"):
        interviews._add_market_index(purchases().iloc[[3]], "ResidenceRegion")


@pytest.mark.parametrize("market", ["ResidenceRegion", "ResidenceDistrict"])
def test_other_countries_and_cluster_frames_use_the_existing_lookup(interviews, market):
    with pytest.raises(KeyError, match="not in cluster_features columns"):
        interviews._add_market_index(interviews.clusters, market)
    interviews.name = "Elsewhere"
    interviews.data_scheme = {"cluster_features": {}}
    with pytest.raises(KeyError, match="not in cluster_features columns"):
        interviews._add_market_index(purchases(), market)
    assert not interviews.calls


@pytest.mark.requires_s3
def test_sample_markets_by_interview():
    tz = ll.Country("Tanzania")
    homes = tz.household_residence().reorder_levels(["i", "t"])

    def labels(market):
        frame = tz.sample(market=market).reset_index().set_index(["i", "t"])
        assert frame.index.is_unique and len(frame) == 22433
        return frame["m"].astype("string")

    origin, district = labels("Region"), labels("District")
    first = origin.index.get_level_values("t") == "2008-09"
    assert first.sum() == 3265 and origin.isna().sum() == 102 and district.isna().sum() == 111
    region = homes.ResidenceRegion.astype("string").reindex(origin.index).where(~first, origin)
    name = homes.ResidenceDistrict.astype("string").reindex(origin.index).where(~first, district)
    pair = region + " / " + name
    assert labels("ResidenceRegion").equals(region)
    assert labels("ResidenceDistrict").equals(pair)
    assert region.isna().sum() == 89 and pair.isna().sum() == 119
    assert region[origin.isna()].notna().all() and pair[district.isna()].notna().all()
    assert origin.ne(region).sum() == 1425
    regions = region.groupby([region.index.get_level_values("t"), name])
    assert regions.nunique().gt(1).sum() == 25
    assert regions.transform("nunique").gt(1).sum() == 975
    assert district.ne(name).sum() == 2697
    assert pair.nunique() == 274
    assert pair.groupby(level="t").nunique().tolist() == [126, 126, 167, 187, 135, 202]
    assert name.groupby(level="t").nunique().sum() == 918
    assert not name.str.contains(" / ", regex=False).any()
    assert not region.str.contains(" / ", regex=False).any()


@pytest.mark.requires_s3
def test_guide_compares_both_inputs_before_fitting():
    guide = Path(__file__).resolve().parents[1] / "docs/guide/household-residence.md"
    section = guide.read_text().split("### Comparing demand inputs", 1)[1]
    example = section.split("```python\n", 1)[1].split("```", 1)[0]
    counts = []
    namespace = {"print": lambda *values: counts.append(values)}
    exec(compile(example, str(guide), "exec"), namespace)
    assert counts == [("Region", 250617, 22302, 21477),
                      ("ResidenceRegion", 250719, 22316, 21493),
                      ("ResidenceDistrict", 250428, 22286, 21465)]
    # The restriction belongs to the example. The adapter still refuses
    # unnamed markets if the analyst supplies all the rows.
    tz = namespace["tz"]
    x = tz.food_expenditures(market="Region", basis="purchased")
    d = tz.household_characteristics(market="Region")
    with pytest.raises(ValueError, match="missing index keys"):
        namespace["prepare_demand_inputs"](x, d)
