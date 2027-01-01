"""GH #2842: Azerbaijan's Rayon, Liberia's County and EthiopiaRHS's Woreda are `District`.

The served values are compared with the released files, one cluster at a time.
The old names still work in market=, for their own survey only.
"""
import re
import subprocess
import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.country import Country
from lsms_library.null_index_audit import NullIndexKeyWarning
from lsms_library.local_tools import code_label_map, format_id, get_dataframe
from lsms_library.paths import countries_root

OLD = {"Azerbaijan": "Rayon", "EthiopiaRHS": "Woreda", "Liberia": "County"}
#: The association code behind each EthiopiaRHS cluster table.
ERHS = {
    "1994a": ("demo123.dta", "q1c"), "1994b": ("demo123.dta", "q1c"),
    "1995": ("demo123.dta", "q1c"), "1997": ("age_sex_r4.dta", "q1c"),
    "1999": ("roster.tab", "q1c"), "2004": ("consumptionaggregates_123456.tab", "paid"),
    "2009": ("consumptionAggrgates_r7.tab", "pa"),
}


def _declared(country):
    path = countries_root() / country / "_" / "data_scheme.yml"
    loader = type("Loader", (yaml.SafeLoader,), {})
    loader.add_multi_constructor("!", lambda *_: None)
    scheme = yaml.load(path.read_text(encoding="utf-8"), loader)["Data Scheme"]
    return set((scheme.get("cluster_features") or {}))


def _sources(country):
    """{(t, v): label} straight from the released files."""
    root = countries_root() / country
    if country == "Azerbaijan":
        x = get_dataframe(root / "1995/Data/PP.dta")
        return {("1995", format_id(v)): str(int(d)) for v, d in zip(x.ppid, x.raion)}
    if country == "Liberia":
        x = get_dataframe(root / "2018-19/Data/Household/sect1_public.dta",
                          columns=["ea_unique", "county_code"]).drop_duplicates()
        out = {("2018-19", format_id(v)): str(d) for v, d in zip(x.ea_unique, x.county_code)}
        assert len(out) == len(x) == 250
        return out
    names = code_label_map("erhs_village_woreda", [str(root / "_")], value="Woreda", dual_keys=False)
    names = {format_id(k): v for k, v in names.items()}
    out = {}
    for t, (file, code) in ERHS.items():
        x = get_dataframe(root / t / "Data" / file, convert_categoricals=False)
        out |= {(t, v): names[v] for v in x[code].dropna().map(format_id).unique()}
    return out


# --- without survey data -------------------------------------------------

@pytest.mark.parametrize("country", OLD)
def test_the_scheme_declares_district_and_not_the_old_name(country):
    declared = _declared(country)
    assert {"Region", "District"} <= declared and OLD[country] not in declared


def test_no_survey_adds_a_second_name_for_the_district_to_the_pooled_table():
    columns = {c.name: _declared(c.name) for c in countries_root().iterdir()
               if (c / "_" / "data_scheme.yml").exists()}
    assert len(columns) > 30
    assert not {c: names & set(OLD.values()) for c, names in columns.items()
                if names & set(OLD.values())}
    assert set(OLD) < {c for c, names in columns.items() if "District" in names}


def test_azerbaijan_codes_are_digits_without_a_decimal():
    wave = Country("Azerbaijan", preload_panel_ids=False)["1995"]
    clean = wave.formatting_functions["District"]
    assert [clean(x) for x in (82, 82.0, 2)] == ["82", "82", "2"]
    assert pd.isna(clean(float("nan")))


def _stub(name, seen):
    class Stub:
        _add_market_index = Country._add_market_index
        _report_unlabelled_markets = Country._report_unlabelled_markets
        data_scheme = ()

        def _market_lookup(self, column):
            seen.append(column)
            return pd.DataFrame({"t": ["1"], "v": ["a"], "m": ["here"]})
    stub = Stub()
    stub.name = name
    return stub


def _purchases():
    index = pd.MultiIndex.from_tuples([("h1", "1", "a")], names=["i", "t", "v"])
    return pd.DataFrame({"x": [1.0]}, index=index)


@pytest.mark.parametrize("frame", [_purchases(), _purchases().droplevel("i")], ids=["household", "cluster"])
@pytest.mark.parametrize("country", OLD)
def test_the_old_market_name_reads_district_and_says_so(country, frame):
    seen = []
    with pytest.warns(DeprecationWarning, match="Use market='District'") as caught:
        out = _stub(country, seen)._add_market_index(frame, OLD[country])
    assert seen == ["District"] and out.index.unique("m").tolist() == ["here"]
    assert len(caught) == 1 and caught[0].filename == __file__


def test_an_old_name_means_nothing_in_another_survey():
    from lsms_library.country import _RENAMED_MARKETS
    assert _RENAMED_MARKETS == {(c, name): "District" for c, name in OLD.items()}
    for country in [*OLD, "Uganda", "China"]:
        for column in ["Region", "District", *(n for c, n in OLD.items() if c != country)]:
            seen = []
            with warnings.catch_warnings():
                warnings.simplefilter("error")
                _stub(country, seen)._add_market_index(_purchases(), column)
            assert seen == [column]


def _released():
    """The highest version known here: the installed package or a git tag.

    A source checkout has no installed version, so there only the tags count.
    """
    versions = [ll.__version__]
    try:
        versions += subprocess.run(["git", "tag", "--list", "v*"], cwd=Path(__file__).parent,
                                   capture_output=True, text=True, check=True).stdout.split()
    except (OSError, subprocess.CalledProcessError):
        pass
    found = (re.match(r"v?(\d+)\.(\d+)", v) for v in versions)
    return max(tuple(map(int, m.groups())) for m in found if m)


def test_the_old_market_names_are_gone_by_the_release_that_was_announced():
    """Fails from 0.23 on: delete _RENAMED_MARKETS and what reads it, and its tests."""
    from lsms_library.country import _RENAMED_MARKETS_REMOVED_IN
    limit = tuple(map(int, _RENAMED_MARKETS_REMOVED_IN.split(".")[:2]))
    assert _released() < limit, "the old market= names were announced as removed in this release"


@pytest.mark.parametrize("frame", [_purchases(), _purchases().droplevel("i")], ids=["household", "cluster"])
def test_a_later_warning_names_the_market_that_was_typed(frame):
    class Blank(type(_stub("EthiopiaRHS", []))):
        def _market_lookup(self, column):
            return pd.DataFrame({"t": ["2"], "v": ["a"], "m": ["here"]})
    stub = Blank()
    stub.name = "EthiopiaRHS"
    with pytest.warns(DeprecationWarning, match="will be removed in 0.23.0"), \
            pytest.warns(NullIndexKeyWarning, match="market='Woreda'.*no 'District' label"):
        out = stub._add_market_index(frame, "Woreda")
    assert out.index.get_level_values("m").isna().all()


# --- with survey data ----------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.parametrize("country", OLD)
def test_every_cluster_has_the_released_label_cold_and_warm(country, monkeypatch):
    expected = pd.Series(_sources(country), dtype="string").sort_index()
    for no_cache in ("1", ""):  # build it, then read what the build wrote
        monkeypatch.setenv("LSMS_NO_CACHE", no_cache)
        served = ll.Country(country).cluster_features()
        assert OLD[country] not in served and str(served.District.dtype) == "string"
        assert served.index.names == ["t", "v"] and served.index.is_unique
        assert served.District.astype("string").sort_index().to_dict() == expected.to_dict()
    assert {"Azerbaijan": 168, "EthiopiaRHS": 126, "Liberia": 250}[country] == len(expected)
    assert {"Azerbaijan": 68, "EthiopiaRHS": 15, "Liberia": 15}[country] == expected.nunique()


@pytest.mark.requires_s3
@pytest.mark.parametrize("country", OLD)
def test_a_district_is_in_one_region_apart_from_two_azerbaijani_codes(country):
    served = ll.Country(country).cluster_features().dropna(subset=["Region"])
    regions = served.groupby("District", observed=True).Region.agg(lambda x: sorted(set(x)))
    several = {d: tuple(r) for d, r in regions.items() if len(r) > 1}
    assert several == ({"20": ("Near NW", "NearSW"), "57": ("Central", "FarNW")}
                       if country == "Azerbaijan" else {})


@pytest.mark.requires_s3
def test_the_1989_round_still_has_no_cluster_geography():
    country = ll.Country("EthiopiaRHS")
    assert "1989" not in country.cluster_features().index.unique("t")
    sample = country.sample(market="District").reset_index()
    blank = sample[sample.m.isna()]
    assert set(blank.t) == {"1989"} and len(blank) == (sample.t == "1989").sum() == 338


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", ["sample", "household_roster", "cluster_features"])
@pytest.mark.parametrize("country", OLD)
def test_the_old_market_name_serves_the_same_households_and_labels(country, table):
    plain = getattr(ll.Country(country), table)().reset_index()
    expected = plain.set_index(["t", "v"]).index.map(_sources(country))
    with pytest.warns(DeprecationWarning, match=OLD[country]):
        old = getattr(ll.Country(country), table)(market=OLD[country])
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        new = getattr(ll.Country(country), table)(market="District")
    with pytest.warns(DeprecationWarning, match=OLD[country]):
        pooled = ll.Feature(table)([country], market=OLD[country]).xs(country, level="country")
    pd.testing.assert_frame_equal(old, new)
    keys = [k for k in ("i", "t", "pid") if k in plain]
    if table == "cluster_features":
        keys = ["t", "v"]
    want = plain.assign(m=expected).set_index(keys).m.astype("string").sort_index()
    for frame in (old, pooled):
        got = frame.reset_index().set_index(keys).m.astype("string").sort_index()
        pd.testing.assert_series_equal(got, want, check_names=False)


@pytest.mark.requires_s3
def test_the_pooled_table_has_one_district_column():
    rows = ll.Feature("cluster_features")([*OLD, "Guyana"])
    assert set(OLD.values()).isdisjoint(rows.columns)
    named = rows.District.notna().groupby(level="country").sum()
    assert named.to_dict() == {"Azerbaijan": 168, "EthiopiaRHS": 126, "Guyana": 0, "Liberia": 250}


@pytest.mark.requires_s3
def test_food_valuation_gains_a_district_step():
    country = ll.Country("EthiopiaRHS")
    geo = country._valuation_geo(rungs="purchase_gap_median")
    assert list(geo.columns) == ["District", "Region"]
    filled = country.food_expenditures(basis="total", valuation="purchase_gap_median")
    assert "Filled_District" in filled
