"""Exact Serbia and Montenegro Region spellings (GH #2600)."""

import pandas as pd
import pytest

import lsms_library as ll

COUNTRY = "Serbia and Montenegro"
ALIASES = {
    "Šumadija i Pomoravlje": "Šumadija and Pomoravlje"
}


def test_serbia_montenegro_exact_region_aliases():
    owner = ll.Country(COUNTRY, verbose=False, preload_panel_ids=False)
    controls = ["Belgrade"]
    frame = pd.DataFrame({"Region": [*ALIASES, *controls, None]})
    got = owner._apply_categorical_mappings(frame)
    assert got["Region"].iloc[:-1].tolist() == [*ALIASES.values(), *controls]
    assert pd.isna(got["Region"].iloc[-1])
    assert owner._apply_categorical_mappings(got.copy()).equals(got)


# Count distinct source spellings to change in each round.
ALIASES_PER_WAVE = {"2002": 0, "2003": 1}


@pytest.mark.requires_s3
def test_serbia_montenegro_cluster_membership_and_markets():
    owner = ll.Country(COUNTRY, verbose=False)
    direct = owner.cluster_features()
    pooled = ll.Feature("cluster_features")([COUNTRY]).xs(COUNTRY, level="country")
    assert pooled.Region.nunique() == 6
    counts = pooled.Region.eq("Šumadija and Pomoravlje").groupby(level="t").sum()
    assert counts.to_dict() == {"2002": 109, "2003": 53}
    for frame in (direct, pooled):
        assert set(frame.index.get_level_values("t")) == set(ALIASES_PER_WAVE)
    for wave, changed in ALIASES_PER_WAVE.items():
        source = owner[wave].cluster_features().reset_index()[["v", "Region"]]
        source = source.drop_duplicates().set_index("v")["Region"].astype("string")
        assert source.index.is_unique
        expected = source.replace(ALIASES)
        assert len(set(source.dropna()) & set(ALIASES)) == changed
        assert source.nunique() == expected.nunique() == 6
        for frame in (direct, pooled):
            served = frame.xs(wave, level="t")["Region"].astype("string")
            same_keys = (len(served) == len(source) and served.index.is_unique
                         and served.index.isin(source.index).all())
            assert same_keys
            matched = served.reindex(source.index).equals(expected)
            assert matched
    for frame in (owner.sample(market="Region"),
                  ll.Feature("sample")([COUNTRY], market="Region")):
        market = frame.index.get_level_values("m")
        assert set(market.dropna()) == set(pooled.Region.dropna())
