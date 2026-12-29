"""Kosovo 2000. Preserve distinct municipality codes in both Region routes (#2602)."""

from collections import Counter

import pytest
import yaml

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

WAVE = countries_root() / "Kosovo" / "2000"
SOURCE = WAVE / "Data" / "ID.dta"


def test_municipality_lookup_uses_the_source_code_before_projection():
    table = yaml.safe_load((WAVE / "_" / "data_info.yml").read_text())["cluster_features"]
    assert table["file"] == "../Data/ID.dta"
    assert table["idxvars"] == {"v": "psu", "i": "hhid"}
    assert table["converted_categoricals"] is False
    assert table["myvars"]["Region"] == [
        "s0i_q07", {"mapping": ["municipality", "s0i_q07", "Preferred Label"]}
    ]
    mapping = ll.Country("Kosovo").categorical_mapping["municipality"]
    assert len(mapping) == mapping.s0i_q07.nunique() == mapping["Preferred Label"].nunique() == 30


@pytest.mark.requires_s3
def test_only_the_two_repeated_labels_change_in_clusters_and_markets():
    labels = get_dataframe(SOURCE, categories_only=True)
    names = dict(labels["s0i_q07"])
    assert len(names) == 30 and len(set(names.values())) == 29
    counts = Counter(names.values())
    expected = {
        k: f"{name} [s0i_q07={int(k)}]" if counts[name] > 1 else name
        for k, name in names.items()
    }
    country = ll.Country("Kosovo")

    fields = ["hhid", "psu", "s0i_q07", "s0i_q09"]
    raw = get_dataframe(SOURCE, columns=fields, convert_categoricals=False)
    assert len(raw) == 2880 and raw.notna().all().all()
    assert raw.s0i_q07.nunique() == 29
    assert raw.groupby("psu")[["s0i_q07", "s0i_q09"]].nunique().eq(1).all().all()
    raw["v"] = raw.psu.map(format_id)
    raw["i"] = raw.hhid.map(format_id)
    raw["Region"] = raw.s0i_q07.map(expected).astype("string")
    raw["Rural"] = raw.s0i_q09.map(labels["s0i_q09"]).astype("string")
    assert raw[["Region", "Rural"]].notna().all().all()
    changed = raw.Region.ne(raw.s0i_q07.map(names))
    groups = raw[changed].groupby("Region")
    assert sorted(zip(groups.size(), groups.v.nunique())) == [(104, 13), (312, 39)]

    hh = raw.set_index("i", verify_integrity=True)
    psu = raw.drop_duplicates("v").set_index("v", verify_integrity=True)
    assert len(psu) == 360

    def read(name, feature, **options):
        if feature:
            result = ll.Feature(name)(["Kosovo"], **options).xs("Kosovo", level="country")
        else:
            result = getattr(country, name)(**options)
        return result.xs("2000", level="t")

    for use_feature in (False, True):
        clusters = read("cluster_features", use_feature)
        assert len(clusters) == len(psu) and clusters.index.is_unique
        assert clusters.Region.nunique() == 29
        sample = read("sample", use_feature)
        assert len(sample) == len(hh) and sample.index.is_unique
        assert sample.v.astype("string").reindex(hh.index).equals(hh.v.astype("string"))
        assert sample.Rural.astype("string").reindex(hh.index).equals(hh.Rural)
        for field in ("Region", "Rural"):
            assert clusters[field].astype("string").reindex(psu.index).equals(psu[field])
            # Household markets replace v with m. Check the link above on sample itself.
            market = read("sample", use_feature, market=field)
            assert market.index.names == ["i", "m"] and "v" not in market
            markets = market.reset_index().set_index("i", verify_integrity=True)
            assert len(markets) == len(hh)
            assert markets.weight.reindex(sample.index).equals(sample.weight)
            assert markets.m.astype("string").reindex(hh.index).equals(hh[field])
            assert markets.Rural.astype("string").reindex(hh.index).equals(hh.Rural)

    wave = country["2000"].cluster_features().xs("2000", level="t")
    assert wave.Region.astype("string").reindex(psu.index).equals(psu.Region)
    mapping = country.categorical_mapping["municipality"]
    assert mapping.set_index("s0i_q07")["Preferred Label"].to_dict() == expected
