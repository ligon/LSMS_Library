"""Tanzania's geography declarations follow the sampled covers, wave by wave."""

import re

import pytest

import lsms_library as ll
from lsms_library.derivations import derivation_records
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


def _records():
    return load_yaml(countries_root() / "Tanzania" / "_" / "sampling.yml")["Sampling"]


def test_cluster_labels_have_their_own_coverage_and_boundaries():
    survey = ll.Country("Tanzania", preload_panel_ids=False)
    scheme = survey.resources["Data Scheme"]
    assert {"Region", "District"} <= scheme["cluster_features"].keys()
    assert {"Region", "District"}.isdisjoint(scheme["sample"])
    records = _records()
    expected = {
        # Region definition, District definition, District coverage
        "2008-09": ("first", "first", "complete"),
        "2010-11": ("same-definition", "same-definition", "partial"),
        "2012-13": ("same-definition", "changed", "complete"),
        "2014-15": ("changed", "changed", "complete"),
        "2019-20": ("changed", "changed", "complete"),
        "2020-21": ("changed", "changed", "complete"),
    }
    assert list(records) == survey.waves == list(expected)
    for wave, (region, district, coverage) in expected.items():
        geo = records[wave]["geography"]
        assert set(geo) == {"cluster_features"}
        fields = geo["cluster_features"]
        assert set(fields) == {"Region", "District"}
        assert fields["Region"]["coverage"] == "complete"
        assert fields["District"]["coverage"] == coverage
        assert fields["Region"]["parents"] == []
        assert fields["District"]["parents"] == ["Region"]
        for name, level, comparison in (("Region", "region", region),
                                        ("District", "district", district)):
            field = fields[name]
            assert field["level"] == level
            assert field["comparability"] == comparison
            assert field["source_type"] == "derived-from-data"
            assert field["confidence"] == "high"
            assert field["locator"] and field["meaning"]
            if comparison == "changed" or field["coverage"] == "partial":
                assert field["note"].strip()


def test_upd_district_names_follow_the_registered_derivations_only_in_early_rounds():
    records = _records()
    rules = derivation_records("Tanzania")
    prefix = "Tanzania::cluster_features::upd-district-name-from-"
    plurality = rules[prefix + "round-3"]
    exceptions = rules[prefix + "id-digit"]
    for number, wave in enumerate(("2008-09", "2010-11", "2012-13", "2014-15"), 1):
        fields = records[wave]["geography"]["cluster_features"]
        for field in fields.values():
            assert "2008-15/Data/upd4_hh_a.dta" in field["source"]
            assert f"round {number}" in field["source"]
            assert "clusterid" in field["source"]
        assert "ha_01_1" in fields["Region"]["source"]
        district = fields["District"]
        assert {"ha_01_1", "ha_02_1", "ha_02_2"} <= set(re.findall(r"\w+", district["source"]))
        assert ("upd_district_code" in district["source"]) == (wave in plurality.waves)
        for rule in (plurality, exceptions):
            function = rule.function.split(":")[-1]
            assert (function in district["locator"]) == (wave in rule.waves)


@pytest.mark.parametrize("wave, region, district, key", [
    ("2019-20", "t0_region", "t0_district", "clusterid"),
    ("2020-21", "hh_a01_1", "hh_a02_1", "y5_cluster"),
])
def test_sdd_frame_and_wave_five_cover_are_distinct_sources(wave, region, district, key):
    cover = ll.Country("Tanzania", preload_panel_ids=False)[wave].resources["cluster_features"]
    fields = _records()[wave]["geography"]["cluster_features"]
    assert cover["idxvars"]["v"] == key
    for name, variable in (("Region", region), ("District", district)):
        binding = cover["myvars"][name]
        # A formatter can accompany the native variable in a YAML list.
        assert variable in (binding if isinstance(binding, list) else [binding])
        source = fields[name]["source"]
        assert f"{wave}/Data/{cover['file']}" in source
        assert variable in source and key in source and "hh_tracking_status" in source
        assert f"{wave}/_/mapping.py" in fields[name]["locator"]
