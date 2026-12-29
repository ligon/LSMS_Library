"""Exact Uganda District spellings (GH #2604)."""

import pandas as pd
import pytest

import lsms_library as ll

COUNTRY = "Uganda"


def test_district_aliases_change_only_case():
    owner = ll.Country(COUNTRY, verbose=False, preload_panel_ids=False)
    table = owner.categorical_mapping["District"]
    raw, preferred = table["Original Label"], table["Preferred Label"]
    assert len(table) == 107 and raw.is_unique and preferred.is_unique
    assert raw.str.upper().equals(preferred)
    assert not set(raw).intersection(preferred)
    frame = pd.DataFrame({"District": ["Bugiri", "BUGWERI", "Ntugamo", "Ntungamo",
                                       "Luwero", "Luweero", "Miyana", "229", None]})
    got = owner._apply_categorical_mappings(frame)["District"]
    assert got.iloc[:-1].tolist() == ["BUGIRI", "BUGWERI", "Ntugamo", "NTUNGAMO",
                                      "LUWERO", "LUWEERO", "Miyana", "229"]
    assert pd.isna(got.iloc[-1])


@pytest.mark.requires_s3
@pytest.mark.parametrize("table, distinct", [("sample", 140), ("cluster_features", 138)])
def test_pooled_names_and_markets_keep_the_recorded_codes(table, distinct):
    owner = ll.Country(COUNTRY, verbose=False)
    aliases = owner.categorical_mapping["District"]["Original Label"]
    direct = getattr(owner, table)()["District"].astype("string")
    pooled = ll.Feature(table)([COUNTRY]).xs(COUNTRY, level="country")
    matched = direct.equals(pooled["District"].astype("string"))
    assert matched
    names = direct[direct.str.isnumeric().eq(False)]
    assert names.nunique() == names.str.casefold().nunique() == distinct
    assert not names.isin(aliases).any()
    assert {"BUGIRI", "BUGWERI"} <= set(names)
    for wave in ("2009-10", "2013-14"):
        codes = direct.xs(wave, level="t").dropna()
        assert len(codes) and codes.str.isnumeric().all()
    market = ll.Feature(table)([COUNTRY], market="District")
    assert len(market) == len(direct)
    own = market["District"].astype("string")
    label = market.index.get_level_values("m").astype("string")
    assert not label.isin(aliases).any()
    agrees = own.dropna().reset_index(drop=True).equals(
        pd.Series(label[own.notna().to_numpy()], dtype="string"))
    assert agrees
