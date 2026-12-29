"""Exact Iraq Region spellings (GH #2598)."""

import pandas as pd
import pytest

import lsms_library as ll

COUNTRY = "Iraq"
ALIASES = {
    "anbar": "ANBAR",
    "babylon": "BABYLON",
    "baghdad": "BAGHDAD",
    "basrah": "BASRAH",
    "diyala": "DIYALA",
    "duhok": "DUHOK",
    "erbil": "ERBIL",
    "kerbela": "KERBELA",
    "kirkuk": "KIRKUK",
    "maysan": "MAYSAN",
    "muthanna": "MUTHANNA",
    "najaf": "NAJAF",
    "qadisiya": "QADISIYA",
    "salah al-deen": "SALAH AL-DEEN",
    "sulaimaniya": "SULAIMANIYA",
    "thi-qar": "THI-QAR",
    "wasit": "WASIT"
}


def test_iraq_exact_region_aliases():
    owner = ll.Country(COUNTRY, verbose=False, preload_panel_ids=False)
    controls = ["mosul", "NAINAWA"]
    frame = pd.DataFrame({"Region": [*ALIASES, *controls, None]})
    got = owner._apply_categorical_mappings(frame)
    assert got["Region"].iloc[:-1].tolist() == [*ALIASES.values(), *controls]
    assert pd.isna(got["Region"].iloc[-1])
    assert owner._apply_categorical_mappings(got.copy()).equals(got)


# Count distinct source spellings to change in each round.
ALIASES_PER_WAVE = {"2006-07": 17, "2012": 0}


@pytest.mark.requires_s3
def test_iraq_cluster_membership_and_markets():
    owner = ll.Country(COUNTRY, verbose=False)
    direct = owner.cluster_features()
    pooled = ll.Feature("cluster_features")([COUNTRY]).xs(COUNTRY, level="country")
    assert pooled.Region.nunique() == 19
    assert {"mosul", "NAINAWA"} <= set(pooled.Region)
    for frame in (direct, pooled):
        assert set(frame.index.get_level_values("t")) == set(ALIASES_PER_WAVE)
    for wave, changed in ALIASES_PER_WAVE.items():
        source = owner[wave].cluster_features().reset_index()[["v", "Region"]]
        source = source.drop_duplicates().set_index("v")["Region"].astype("string")
        assert source.index.is_unique
        expected = source.replace(ALIASES)
        assert len(set(source.dropna()) & set(ALIASES)) == changed
        assert source.nunique() == expected.nunique() == 18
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
