"""Geography served by ESS surveys and GHS visits, without building any tables."""

import pytest

from lsms_library import Country
from lsms_library.countries.Ethiopia._.ethiopia import CLUSTER_AGRICULTURE_SOURCES
from lsms_library.countries.Nigeria._ import nigeria


def _cluster_fields(survey, wave, levels):
    assert set(survey.sampling) == set(survey.waves)
    geography = survey.sampling[wave].geography
    # Neither sample producer publishes its intermediate location labels.
    assert set(geography) == {"cluster_features"}
    fields = geography["cluster_features"]
    assert set(fields) == {"Region", "District"}
    scheme = survey.resources["Data Scheme"]
    assert set(fields) <= set(scheme["cluster_features"])
    assert set(fields).isdisjoint(scheme["sample"])
    for name, level in levels.items():
        field = fields[name]
        assert field["coverage"] == "complete"
        assert field["level"] == level
        assert field["parents"] == []
        expected = "first" if wave == survey.waves[0] else "same-definition"
        assert field["comparability"] == expected
        assert field["source_type"] == "derived-from-data"
        assert field["confidence"] == "high"
        assert field["locator"] and field["meaning"]
    return fields


@pytest.mark.parametrize("wave", CLUSTER_AGRICULTURE_SOURCES)
def test_ess_region_label_and_self_contained_zone_key(wave):
    survey = Country("Ethiopia", preload_panel_ids=False)
    fields = _cluster_fields(survey, wave, {"Region": "region", "District": "zone"})
    main = survey[wave].resources["cluster_features"]["df_main"]
    spec = CLUSTER_AGRICULTURE_SOURCES[wave]
    assert main["file"] == spec["cover"]
    covers = [main["file"]]
    if wave != "2011-12":  # Only these surveys gained EAs from planting.
        covers.append(spec["agri"])
    region = main["myvars"]["Region"]
    zone = main["myvars"]["District"]
    assert (region, zone) == ("saq01", "saq02")
    for name, variables in (("Region", region), ("District", f"{region}, {zone}")):
        assert fields[name]["source"].split(" and ") == [
            f"{wave}/Data/{cover} ({variables})" for cover in covers
        ]
    assert "categorical_mapping.org" in fields["Region"]["locator"]
    assert "RRZZ" in fields["District"]["meaning"]
    assert "zone_key" in fields["District"]["locator"]
    if wave == "2015-16":
        # The earlier household cover helps locate EAs only.
        for field in fields.values():
            assert "ea_id2_crosswalk" in field["locator"]
            assert "2013-14/Data/sect_cover_hh_w2.dta" in field["locator"]
    if wave == "2018-19":
        assert "uppercase" in fields["Region"]["note"].lower()
        assert "padded text" in fields["District"]["note"]
    if wave == "2021-22":
        assert "Tigray" in fields["Region"]["note"]


@pytest.mark.parametrize("wave", nigeria.waves)
def test_ghs_own_visit_labels_even_when_the_point_file_is_shared(wave):
    survey = Country("Nigeria", preload_panel_ids=False)
    fields = _cluster_fields(
        survey, wave, {"Region": "geopolitical zone", "District": "state"}
    )
    folder = survey[wave].file_path.name
    spec = nigeria.ROUND_COVERS[folder]
    pp, ph = nigeria.PP_QUARTER[folder], nigeria.PH_QUARTER[folder]
    assert wave in (pp, ph)
    visit = "pp" if wave == pp else "ph"
    assert survey.sampling[wave].location["shared_with"] == (ph if wave == pp else pp)
    contributors = [visit]
    if wave == "2012Q3":
        contributors.append("pp_supplement")
    if wave == "2016Q1":
        contributors.append("ph_roster")
    for name, variable in (("Region", "zone"), ("District", "state")):
        field = fields[name]
        assert field["source"].split(" and ") == [
            f"{folder}/Data/{spec[role]} ({variable})" for role in contributors
        ]
        assert f"categorical_mapping.org {name}" in field["locator"]
        if wave in {"2019Q1", "2024Q1"}:
            # Same-location reuse affects identity, not the source of the answer.
            answer = "hhsmlc" if wave == "2019Q1" else "hh_moved"
            assert answer in field["note"] and "market" in field["note"]
    assert "Federal Capital Territory" in fields["District"]["meaning"]
    if folder == "2023-24":
        assert survey.sampling[wave].strata_holds == "decoded-code"
        assert "Original Strata (Zone)" in fields["Region"]["meaning"]
        assert "FCT Abuja" in fields["District"]["meaning"]
