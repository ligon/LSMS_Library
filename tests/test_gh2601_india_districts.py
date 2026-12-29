"""Exact India District spellings (GH #2601)."""

import pandas as pd
import pytest

import lsms_library as ll

COUNTRY = "India"
ALIASES = {
    "Allahaba": "Allahabad",
    "Gorakhpu": "Gorakhpur",
    "Jehanaba": "Jehanabad"
}


def test_india_exact_district_aliases():
    owner = ll.Country(COUNTRY, verbose=False, preload_panel_ids=False)
    controls = ["Vaishali"]
    frame = pd.DataFrame({"District": [*ALIASES, *controls, None]})
    got = owner._apply_categorical_mappings(frame)
    assert got["District"].iloc[:-1].tolist() == [*ALIASES.values(), *controls]
    assert pd.isna(got["District"].iloc[-1])
    assert owner._apply_categorical_mappings(got.copy()).equals(got)


# Count distinct source spellings to change in each round.
ALIASES_PER_WAVE = {"1997-98": 3}


@pytest.mark.requires_s3
def test_india_cluster_membership_and_markets():
    owner = ll.Country(COUNTRY, verbose=False)
    direct = owner.cluster_features()
    pooled = ll.Feature("cluster_features")([COUNTRY]).xs(COUNTRY, level="country")
    assert pooled.District.nunique() == 25
    sizes = pooled.District.value_counts()
    assert sizes.reindex(["Jehanabad", "Allahabad", "Gorakhpur"]).tolist() == [3, 6, 6]
    assert "Vaishali" in sizes
    for frame in (direct, pooled):
        assert set(frame.index.get_level_values("t")) == set(ALIASES_PER_WAVE)
    for wave, changed in ALIASES_PER_WAVE.items():
        source = owner[wave].cluster_features().reset_index()[["v", "District"]]
        source = source.drop_duplicates().set_index("v")["District"].astype("string")
        assert source.index.is_unique
        expected = source.replace(ALIASES)
        assert len(set(source.dropna()) & set(ALIASES)) == changed
        assert source.nunique() == expected.nunique() == 25
        for frame in (direct, pooled):
            served = frame.xs(wave, level="t")["District"].astype("string")
            same_keys = (len(served) == len(source) and served.index.is_unique
                         and served.index.isin(source.index).all())
            assert same_keys
            matched = served.reindex(source.index).equals(expected)
            assert matched
    for frame in (owner.sample(market="District"),
                  ll.Feature("sample")([COUNTRY], market="District")):
        market = frame.index.get_level_values("m")
        assert set(market.dropna()) == set(pooled.District.dropna())
