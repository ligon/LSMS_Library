"""Stable household keys and settlement markets in Tajikistan (#2653, #2651)."""
from types import SimpleNamespace
import runpy

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import Country
from lsms_library.paths import countries_root


NAME = "Tajikistan"


def test_format_clusters_before_concatenating_numeric_waves():
    module = runpy.run_path(str(countries_root() / NAME / "_" / "tajikistan.py"))
    keys = pd.concat([
        pd.Series([1, 2, 10]).map(module["v"]),
        pd.Series([3., float("nan")]).map(module["v"]),
        pd.Series(["001", "10.0"]).map(module["v"]),
    ], ignore_index=True)
    assert pd.isna(keys.iloc[4])
    assert keys.dropna().tolist() == ["1", "2", "10", "3", "001", "10"]


@pytest.mark.parametrize("fallback", [False, True])
def test_market_lookup_preserves_wave_answers(fallback):
    raw = pd.DataFrame(
        {"Rural": ["rural", "urban"]},
        index=pd.MultiIndex.from_product([["2007"], ["01", "02"]], names=["t", "v"]),
    )
    lookup = SimpleNamespace(
        cluster_features=lambda: raw.iloc[:0] if fallback else raw,
        data_scheme=["cluster_features"], resources={},
    )

    class Markets:
        name = NAME
        waves = ["2007"]
        categorical_mapping = Country(NAME, preload_panel_ids=False).categorical_mapping
        _apply_categorical_mappings = Country._apply_categorical_mappings

        def __getitem__(self, wave):
            assert wave == "2007"
            return lookup

        def cluster_features(self):
            assert fallback
            return self._apply_categorical_mappings(raw.copy())

    table = Country._market_lookup(Markets(), "Rural")
    assert table.v.tolist() == ["01", "02"]
    assert table.m.tolist() == ["Rural", "Urban"]
    assert raw.Rural.tolist() == ["rural", "urban"]


@pytest.mark.requires_s3
def test_direct_cluster_matches_survive_coverage_expansion():
    def country():
        return ll.Country(NAME)

    def single():
        return country().sample(waves=["2007"]).sort_index()

    first = single()
    country().sample(waves=["2007"], market="Region")
    pd.testing.assert_frame_equal(first, single(), check_exact=True)
    sample = country().sample()
    pd.testing.assert_frame_equal(first, single(), check_exact=True)
    clusters = country().cluster_features()
    counts = {"1999": (2000, 125, 2000), "2003": (4160, 208, 4160),
              "2007": (4860, 267, 4806), "2009": (1503, 167, 1503)}
    assert set(sample.index.unique("t")) == set(counts)
    for wave, (households, areas, linked) in counts.items():
        keys = sample.xs(wave, level="t").v
        index = clusters.xs(wave, level="t").index
        assert len(keys) == households and keys.notna().all()
        assert len(index) == areas and index.is_unique
        assert keys.isin(index).sum() == linked  # no conversions at the join
    feature = ll.Feature("sample")([NAME], waves=["2007"]).droplevel("country")
    pd.testing.assert_frame_equal(first, feature.sort_index(), check_exact=True)


@pytest.mark.requires_s3
def test_rural_cluster_and_household_markets_agree_where_linked():
    clusters = ll.Country(NAME).cluster_features(market="Rural")
    shared = ll.Feature("cluster_features")([NAME], market="Rural").droplevel("country")
    pd.testing.assert_frame_equal(clusters.sort_index(), shared.sort_index(), check_exact=True)
    assert set(clusters.index.unique("m")) == {"Rural", "Urban"}
    assert clusters.index.get_level_values("m").tolist() == clusters.Rural.tolist()
    labels = clusters.reset_index().set_index(["t", "v"]).m
    # A market request replaces v with m. Recover v on the household key.
    country = ll.Country(NAME)
    markets = country.sample(market="Rural").reset_index()
    sample = markets.merge(country.sample().reset_index()[["t", "i", "v"]],
                           on=["t", "i"], validate="one_to_one")
    assert len(sample) == len(markets) == 12523
    joined = sample.join(labels.rename("settlement"), on=["t", "v"], validate="many_to_one")
    missing = joined.settlement.isna()
    assert missing.sum() == 54 and joined.loc[missing, "t"].eq("2007").all()
    assert joined.loc[missing, "m"].notna().all()
    assert joined.loc[~missing, "m"].eq(joined.loc[~missing, "settlement"]).all()
