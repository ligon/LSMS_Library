"""GH #2619. Check the seven single-wave records against their actual bindings."""

import pytest

import lsms_library as ll


@pytest.mark.parametrize("country,wave,field,level,holds", [
    ("Cambodia", "2019-20", "s01q02", "province", "geographic-proxy"),
    ("China", "1995-97", "hid", "province", "absent"),
    ("Guatemala", "2000", "region", "region", "geographic-proxy"),
    ("Guyana", "1992", "RGN", "administrative region", "native-code"),
    ("Liberia", "2018-19", "region", "unknown", "absent"),
    ("Peru", "1994", "a01", "department", "absent"),
    ("South Africa", "1993", "newprov", "province", "geographic-proxy"),
])
def test_first_cluster_geography_matches_its_source(country, wave, field, level, holds):
    owner = ll.Country(country, preload_panel_ids=False)
    config = owner[wave].resources
    cluster = config["cluster_features"]
    record = owner.sampling[wave]
    assert record.strata_holds == holds
    assert set(record.geography) == {"cluster_features"}
    fields = record.geography["cluster_features"]
    expected = {"Region", "District"}
    if "County" in cluster["myvars"]:
        expected.add("County")
    assert set(fields) == expected

    # China derives its province from a one-element list binding for hid.
    assert cluster["myvars"]["Region"] == ([field] if country == "China" else field)
    path = cluster["file"]
    if isinstance(path, list):
        path, = path
    region = fields["Region"]
    assert f"{wave}/Data/{path.removeprefix('../Data/')}" in region["source"]
    assert field in region["source"]
    key = cluster["idxvars"]["v"]
    for component in key if isinstance(key, list) else [key]:
        assert component in region["source"]
    assert region["coverage"] == "complete"
    assert region["level"] == level
    assert region["parents"] == ("unknown" if country == "Liberia" else [])
    assert region["comparability"] == "first"
    for earlier in owner.waves[:owner.waves.index(wave)]:
        assert "cluster_features" not in owner[earlier].resources
        assert not owner.sampling.get(earlier, {}).get("geography")
    assert "District" not in cluster["myvars"]
    assert fields["District"]["coverage"] == "absent"

    # Guyana's sample combines a cover and a weight lookup. A geographic
    # proxy in strata also does not create a sample.Region column.
    sample = config["sample"]
    sources = [sample[name] for name in sample.get("dfs", [])] or [sample]
    for source in sources:
        assert {"Region", "District"}.isdisjoint(source["myvars"])


def test_liberia_county_has_its_own_definition_on_the_full_ea_key():
    owner = ll.Country("Liberia", preload_panel_ids=False)
    fields = owner.sampling["2018-19"].geography["cluster_features"]
    config = owner["2018-19"].resources
    cluster = config["cluster_features"]
    assert cluster["idxvars"]["v"] == config["sample"]["myvars"]["v"] == "ea_unique"
    assert cluster["myvars"]["County"] == "county_code"
    county = fields["County"]
    assert county["coverage"] == "complete"
    assert county["level"] == "county"
    assert county["parents"] == []
    assert county["comparability"] == "first"
    assert "county_code" in county["source"]
    assert "reg_cluster" in fields["Region"]["note"]
    for field in (county, fields["Region"]):
        assert "ea_unique" in field["source"]
        assert "Montserrado" in field["note"]
