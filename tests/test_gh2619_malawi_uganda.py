"""Geography on the two tables can have different coverage and reference dates."""

import pytest

import lsms_library as ll


TABLES = ("cluster_features", "sample")
FIELDS = ("Region", "District")


@pytest.mark.parametrize("country", ["Malawi", "Uganda"])
def test_geography_covers_both_tables_in_each_public_wave(country):
    survey = ll.Country(country, preload_panel_ids=False)
    records = survey.sampling
    assert set(records) == set(survey.waves)
    gaps = {"2009-10", "2010-11", "2011-12", "2018-19", "2019-20"} if country == "Uganda" else set()
    for wave in survey.waves:
        geo = records[wave].geography
        assert set(geo) == set(TABLES)
        for table in TABLES:
            assert set(geo[table]) == set(FIELDS)
            for column in FIELDS:
                field = geo[table][column]
                # All 2010-11 household regions are present, even on conflicting EAs.
                partial = wave in gaps and (wave, table, column) != ("2010-11", "sample", "Region")
                assert field["coverage"] == ("partial" if partial else "complete")
                assert field["level"] == column.lower()
                assert (field["comparability"] == "first") == (wave == survey.waves[0])
                assert f"{wave}/_/data_info.yml" in field["locator"]
                if column == "Region" or country == "Malawi":
                    assert field["parents"] == []


@pytest.mark.parametrize("table", TABLES)
def test_malawi_city_scope_changes_even_with_the_same_regions(table):
    records = ll.Country("Malawi", preload_panel_ids=False).sampling
    ihs2 = records["2004-05"].geography[table]
    ihs3 = records["2010-11"].geography[table]
    assert "sec_a.dta, dist" in ihs2["District"]["source"]
    assert "sec_a.dta, region" in ihs2["Region"]["source"]
    for column in FIELDS:
        assert "hh_mod_a_filt.dta, hh_a01" in ihs3[column]["source"]
    assert ihs3["Region"]["comparability"] == "same-definition"
    assert ihs3["District"]["comparability"] == "changed"
    for name in ("Blantyre City", "Lilongwe City", "Mzimba", "Mzuzu City", "Zomba City"):
        assert name in ihs2["District"]["note"]
        assert name in ihs3["District"]["note"]


@pytest.mark.parametrize("column", FIELDS)
def test_malawi_panel_timing_and_ihs6_only_clusters(column):
    records = ll.Country("Malawi", preload_panel_ids=False).sampling
    for wave in ("2013-14", "2016-17", "2019-20"):
        geo = records[wave].geography
        assert "dist_to_IHS3location" in geo["cluster_features"][column]["source"]
        assert "dist_to_IHS3location" not in geo["sample"][column]["source"]
    for wave, period in (("2016-17", "baseline"), ("2019-20", "current")):
        for table in TABLES:
            field = records[wave].geography[table][column]
            assert "Cross_Sectional/" in field["source"] and "Panel/" in field["source"]
            assert period in field["meaning"].lower()
            assert field["comparability"] == "changed"
    last = records["2024-25"].geography
    assert "Panel/" in last["sample"][column]["source"]
    assert "Panel/" not in last["cluster_features"][column]["source"]
    assert "Cross_Sectional/" in last["cluster_features"][column]["source"]
    assert "Dzaleka Camp" in last["cluster_features"]["District"]["meaning"]


@pytest.mark.parametrize("wave,names", [
    ("2010-11", ("Buvuma", "Katakwi")),
    ("2011-12", ("Kibaale", "Masindi")),
])
def test_uganda_keep_the_reported_household_parent(wave, names):
    geo = ll.Country("Uganda", preload_panel_ids=False).sampling[wave].geography
    district = geo["sample"]["District"]
    assert district["parents"] == ["Region"]
    assert all(name in district["note"] for name in names)
    assert "GSEC1.dta, h1aq1" in district["source"]
    assert "GSEC1.dta, region" in geo["sample"]["Region"]["source"]
    assert geo["cluster_features"]["District"]["parents"] == "unknown"
    if wave == "2011-12":
        assert district["comparability"] == "unknown"
        assert "case" in district["meaning"]


@pytest.mark.parametrize("table", TABLES)
def test_uganda_codes_and_cover_routing(table):
    records = ll.Country("Uganda", preload_panel_ids=False).sampling
    districts = {wave: record.geography[table]["District"] for wave, record in records.items()}
    for wave, variable in (("2009-10", "h1aq1"), ("2013-14", "h1aq1a")):
        field = districts[wave]
        assert field["source"].endswith(f"GSEC1.dta, {variable}")
        assert "code" in field["meaning"] and field["comparability"] == "changed"
    for column in FIELDS:
        source = records["2015-16"].geography[table][column]["source"]
        assert "gsec1.dta" in source and "AGSEC1.dta" in source
    mixed = districts["2015-16"]
    assert "unlabelled numeric" in f'{mixed["meaning"]} {mixed["note"]}'
    assert "distirct_name" in districts["2018-19"]["source"]
    assert "HH/gsec1.dta, district, s1aq04a" in districts["2019-20"]["source"]


def test_uganda_parish_projection_changes_while_the_household_keeps_its_region_field():
    geo = ll.Country("Uganda", preload_panel_ids=False).sampling["2013-14"].geography
    cluster, household = (geo[table]["Region"] for table in TABLES)
    assert cluster["source"] == household["source"]
    assert "parish" in cluster["meaning"]
    assert cluster["comparability"] == "changed"
    assert household["comparability"] == "same-definition"
