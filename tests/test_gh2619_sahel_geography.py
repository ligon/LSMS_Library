"""Geography of the served Sahel cluster fields (GH #2619 and #2616)."""

import pytest

import lsms_library as ll


@pytest.mark.parametrize(
    "name, region_level, has_district",
    [
        ("Benin", "department", False),
        ("Burkina_Faso", "region", True),
        ("Guinea-Bissau", "region", False),
        ("Niger", "region", True),
        ("Senegal", "region", False),
    ],
)
def test_cluster_geography_uses_each_wave_source(name, region_level, has_district):
    country = ll.Country(name)
    records = country.sampling
    assert set(records) == set(country.waves)
    for position, wave in enumerate(country.waves):
        record = records[wave]
        # None of these samples exposes the geography inside its stratum
        # as a separate Region or District column.
        assert set(record.geography) == {"cluster_features"}
        fields = record.geography["cluster_features"]
        assert set(fields) == {"Region", "District"}
        assert fields["Region"]["level"] == region_level
        assert fields["Region"]["parents"] == []
        expected = "same-definition" if position else "first"
        assert fields["Region"]["comparability"] == expected

        spec = country[wave].resources["cluster_features"]
        main = spec.get("df_main", spec)
        files = main["file"]
        if isinstance(files, str):
            files = [files]
        for column, field in fields.items():
            if column == "District" and not has_district:
                assert column not in main["myvars"]
                assert field["coverage"] == "absent"
                continue
            assert field["coverage"] == "complete"
            variable = main["myvars"][column]
            if isinstance(variable, list):  # Senegal applies an inline spelling map.
                variable = variable[0]
            assert variable in field["source"]
            for path in files:
                assert f"{wave}/Data/{path}" in field["source"]


def test_burkina_provinces_and_regions_come_from_both_current_covers():
    records = ll.Country("Burkina_Faso").sampling
    for wave, expected in [
        ("2014", "first"),
        ("2018-19", "same-definition"),
        ("2021-22", "same-definition"),
    ]:
        district = records[wave].geography["cluster_features"]["District"]
        assert district["level"] == "province"
        assert district["parents"] == []
        assert district["comparability"] == expected
    emc = records["2014"].geography["cluster_features"]["District"]
    assert "derive_zd_modal_province" in emc["locator"]
    followup = records["2021-22"]
    assert followup.location["linkage"] == "borrowed"
    for field in followup.geography["cluster_features"].values():
        assert "Panel/s00_me_bfa2021.dta" in field["source"]
        assert "Cross_Section/s00_me_bfa2021.dta" in field["source"]
        assert "2018-19/Data/" not in field["source"]


def test_niger_district_changes_even_when_cluster_ids_are_stable():
    records = ll.Country("Niger").sampling
    assert records["2014-15"].cluster_id_continuity == "stable"
    assert records["2018-19"].cluster_id_continuity == "redefined"
    for wave, level, comparison, variable in [
        ("2011-12", "stratum", "first", "strate"),
        ("2014-15", "department", "changed", "MS00Q11"),
        ("2018-19", "department or city", "changed", "s00q02"),
        ("2021-22", "department or city", "same-definition", "s00q02"),
    ]:
        district = records[wave].geography["cluster_features"]["District"]
        assert district["level"] == level
        assert district["comparability"] == comparison
        assert variable in district["source"]
        if level == "department or city":
            assert "Ville de" in district["meaning"]
