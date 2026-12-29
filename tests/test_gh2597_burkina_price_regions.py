"""Exact Burkina_Faso Region spellings (GH #2597)."""

import pandas as pd
import pytest

import lsms_library as ll

COUNTRY = "Burkina_Faso"
ALIASES = {
    "Boucle Du Mouhoun": "Boucle du Mouhoun",
    "Centre Sud": "Centre-Sud",
    "Plateau Central": "Plateau-Central"
}


def test_region_on_the_price_index_preserves_native_codes():
    owner = ll.Country(COUNTRY, verbose=False, preload_panel_ids=False)
    idx = pd.MultiIndex.from_product([["2021-22"], list(ALIASES)], names=["t", "Region"])
    frame = pd.DataFrame({"RegionCode": [30, 20, 10]}, index=idx)
    got = owner._apply_categorical_mappings(frame)
    assert got.index.get_level_values("Region").tolist() == list(ALIASES.values())
    assert got["RegionCode"].tolist() == [30, 20, 10]
    assert owner._apply_categorical_mappings(got.copy()).equals(got)


@pytest.mark.requires_s3
def test_all_price_regions_align_without_moving_an_observation():
    wave = "2021-22"
    owner = ll.Country(COUNTRY, verbose=False)
    raw = owner[wave].market_prices().reset_index().set_index("price_obs")
    assert len(raw) == 642_810 and raw.index.is_unique
    before = raw.Region.astype("string")
    # Wave exposes all source spellings, including aliases already mapped by GH #971.
    table = owner.categorical_mapping["Region"].set_index("Alternate Spelling")
    older = table.drop(index=list(ALIASES))["Preferred Label"].to_dict()
    target = before.replace(older).replace(ALIASES)
    affected = before.isin(ALIASES)
    moved = (int(affected.sum()), int(raw.Price[affected].notna().sum()))
    assert moved == (147_153, 85_521)
    clusters = owner.cluster_features().xs(wave, level="t")
    combined = ll.Feature("cluster_features")([COUNTRY]).xs(wave, level="t")
    assert len(combined) == len(clusters) == 1_150
    assert set(combined.Region) == set(clusters.Region) == set(target)
    assert target.nunique() == 13
    assert clusters.Region.isin(ALIASES.values()).sum() == 239
    for prices in (owner.market_prices(), ll.Feature("market_prices")([COUNTRY])):
        p = prices.reset_index().set_index("price_obs")
        same_keys = p.index.is_unique and len(p) == len(raw) and p.index.isin(raw.index).all()
        assert same_keys
        p = p.reindex(raw.index)
        matched = p.Region.astype("string").equals(target)
        assert matched
        prices_present = p.Price.notna().sum()
        assert prices_present == 392_209
        for field in ["RegionCode", "Price", "RecordedWeight", "Reading"]:
            matched = p[field].astype("string").equals(raw[field].astype("string"))
            assert matched, field
