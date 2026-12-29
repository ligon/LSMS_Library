"""Tanzania's selected district displays, independently of its sampling keys."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_residence as residence
from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root


@pytest.fixture(scope="module")
def labels():
    # Household residence reads this file directly. The sampled place
    # takes the Country path, including on a warm market lookup.
    country = ll.Country("Tanzania", preload_panel_ids=False)
    direct = df_from_orgfile(countries_root() / "Tanzania" / "_" / "categorical_mapping.org",
                             name="District")
    pd.testing.assert_frame_equal(direct, country.categorical_mapping["District"])
    assert direct["Original Label"].is_unique
    return direct.set_index("Original Label")["Preferred Label"].to_dict()


def test_exact_inputs_keep_their_spelling_distinctions(labels):
    for name in ("Busokelo", "Chalinze", "Mbalali"):
        assert labels[name.lower()] == labels[name.upper()] == name
    assert labels["MBARALI"] == "Mbarali"
    assert labels["CHAKECHAKE"] == labels["chakechake"] == labels["CHAKE CHAKE"] == "Chake Chake"

    # Reproduce the source keys from printable text. Only the preloaded
    # quotes survive both decoding steps. Check the other codes below.
    for letter, punctuation in [("A", "‘’"), ("A", "\ufffd\ufffd"), ("B", "\ufffd\ufffd")]:
        text = f"KASKAZINI {punctuation[0]}{letter}{punctuation[1]}"
        key = text.encode().decode("cp1252").encode().decode("latin1")
        assert labels[key] == labels[f"KASKAZINI {letter}"] == f"Kaskazini {letter}"


@pytest.mark.requires_s3
def test_2019_20_kaskazini_value_labels_and_address_sources(labels):
    root = countries_root() / "Tanzania"
    cover = root / residence.COVERS["2019-20"]
    codes = get_dataframe(cover, convert_categoricals=False, missing_codes=False)
    categories = get_dataframe(cover, categories_only=True)
    later = get_dataframe(root / residence.COVERS["2020-21"], categories_only=True)
    reference = {int(k): str(v).strip().upper() for k, v in later["hh_a02_1"].items()}
    grid = df_from_orgfile(root / "2008-15" / "_" / "categorical_mapping.org",
                          name="upd_district_code").astype({"Code": int}).set_index("Code")
    verified = codes.loc_info.eq(1)
    preloaded = verified & codes.hh_tracking_status.eq(1)
    for field, code, expected, total, used in [
        ("t0_district", 511, "Kaskazini A", 9, 8),
        ("hh_a02_1", 511, "Kaskazini A", 4, 4),
        ("hh_a02_1", 512, "Kaskazini B", 1, 1),
    ]:
        source = {int(k): str(v).strip() for k, v in categories[field].items()}
        key = source[code]
        assert list(source.values()).count(key) == 1
        assert labels[key] == expected
        assert grid.loc[code, "District"] == reference[code] == expected.upper()
        recorded = codes[field].eq(code)
        selected = preloaded if field == "t0_district" else ~verified
        assert recorded.sum() == total and (recorded & selected).sum() == used


@pytest.mark.requires_s3
def test_chake_chake_is_the_spelling_reported_in_round_four():
    raw = get_dataframe(countries_root() / "Tanzania" / residence.UPD,
                        convert_categoricals=False, missing_codes=False)
    rows = raw.loc[raw["round"].eq(4) & raw.ha_02_2.str.strip().eq("CHAKE CHAKE")]
    assert rows.r_hhid.nunique() == 32
    assert (10 * rows.ha_01_1 + rows.ha_02_1).eq(551).all()


@pytest.mark.requires_s3
def test_displays_in_the_two_district_markets():
    tz = ll.Country("Tanzania")
    sampled = tz.sample(market="District").index.to_frame(index=False)
    home = tz.sample(market="ResidenceDistrict").index.to_frame(index=False)
    clusters = tz.cluster_features().reset_index()
    original = tz.sample().reset_index().merge(
        clusters[["t", "v", "District"]], how="left", on=["t", "v"], validate="many_to_one")
    assert sampled[["i", "t"]].equals(original[["i", "t"]])
    assert sampled.m.astype("string").equals(original.District.astype("string"))
    assert sampled[["i", "t"]].equals(home[["i", "t"]])
    assert sampled.m.isna().sum() == 111 and home.m.isna().sum() == 119
    district = home.m.astype("string").str.rsplit(" / ", n=1).str[-1]
    for name, cluster_counts, origin_counts, home_counts in [
        ("Busokelo", [0, 0, 0, 0, 0, 1], [0, 0, 0, 0, 0, 11], [0, 0, 0, 0, 1, 7]),
        ("Chalinze", [0, 0, 0, 0, 0, 1], [0, 0, 0, 0, 0, 10], [0, 0, 0, 0, 0, 13]),
        ("Mbalali", [0, 0, 0, 0, 0, 4], [0, 0, 0, 0, 0, 32], [0, 0, 0, 0, 1, 33]),
        ("Chake Chake", [7, 7, 7, 4, 0, 7], [56, 65, 75, 32, 0, 62], [56, 62, 68, 32, 0, 48]),
        ("Kaskazini A", [4, 4, 4, 5, 1, 5], [32, 31, 42, 42, 14, 44], [32, 31, 42, 41, 12, 43]),
        ("Kaskazini B", [5, 5, 5, 3, 0, 4], [40, 43, 46, 24, 0, 31], [40, 46, 49, 24, 1, 37]),
    ]:
        assert clusters.District.eq(name).groupby(clusters.t).sum().tolist() == cluster_counts
        assert sampled.m.eq(name).groupby(sampled.t).sum().tolist() == origin_counts
        assert district.eq(name).groupby(home.t).sum().tolist() == home_counts
