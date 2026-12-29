"""Survey areas, household answers and geographic coverage (GH #2619)."""

import pytest

import lsms_library as ll


# Public wave, level, source field and relation to the preceding wave.
REGIONS = {
    "India": [("1997-98", "state", "state", "first")],
    "Iraq": [
        ("2006-07", "governorate", "xgov", "first"),
        ("2012", "governorate", "governorate", "unknown"),
    ],
    "Kazakhstan": [("1996", "oblast", "oblast", "first")],
    "Kosovo": [("2000", "municipality", "s0i_q07", "first")],
    "Pakistan": [("1991", "province", "province", "first")],
    "Serbia": [("2007", "survey region", "region2", "first")],
    "Serbia and Montenegro": [
        ("2002", "survey region", "stratum", "first"),
        ("2003", "survey region", "stratum", "same-definition"),
    ],
    "Tajikistan": [
        ("1999", "survey region", "region", "first"),
        ("2003", "oblast", "oblast", "unknown"),
        ("2007", "oblast", "h_q7", "changed"),
        ("2009", "oblast", "Oblast", "same-definition"),
    ],
}


@pytest.mark.parametrize("name", REGIONS)
def test_survey_fields_have_wave_specific_sources(name):
    country = ll.Country(name, preload_panel_ids=False)
    records = country.sampling
    for wave, level, variable, previous in REGIONS[name]:
        geo = records[wave].geography
        clusters = geo["cluster_features"]
        region = clusters["Region"]
        assert region["level"] == level
        assert region["comparability"] == previous
        assert wave + "/Data/" in region["source"]
        assert variable in region["source"].split()
        assert region["parents"] == []
        assert "served_strata" in records[wave]
        if name == "India":
            district = clusters["District"]
            assert district["level"] == "district"
            assert "district by village" in district["source"]
            assert district["parents"] == []
        else:
            assert clusters["District"]["coverage"] == "absent"
        if name == "Kazakhstan":
            sample = geo["sample"]["Region"]
            assert sample["level"] == level
            assert "by rn" in sample["source"] and "by loc_nr" in region["source"]
        else:
            assert "sample" not in geo


@pytest.mark.requires_s3
def test_pooled_district_blanks_and_unmatched_households_keep_their_meanings():
    rows = ll.Feature("cluster_features")(list(REGIONS))
    attached = rows.attrs["sampling"]
    assert rows.attrs["sampling_resolution"] == {name: "exact" for name in REGIONS}
    assert sum(map(len, attached.values())) == 13
    for name, definitions in REGIONS.items():
        country = ll.Country(name, preload_panel_ids=False)
        assert set(attached[name]) == {entry[0] for entry in definitions}
        for wave, record in attached[name].items():
            part = rows.xs((name, wave), level=("country", "t"))
            assert record == country.sampling[wave]
            fields = record.geography["cluster_features"]
            assert fields["Region"]["coverage"] == "complete"
            assert len(part) and part.Region.notna().all()
            if name == "India":
                assert fields["District"]["coverage"] == "complete"
                assert part.District.notna().all() and part.District.nunique() == 25
                assert part.groupby("District").Region.nunique().eq(1).all()
            else:
                assert fields["District"]["coverage"] == "absent"
                assert part.District.isna().all()

    names = ["Kazakhstan", "Pakistan", "Tajikistan"]
    markets = ll.Feature("sample")(names, market="Region")
    for name, missing in zip(names, [0, 11, 54]):
        assert markets.attrs["sampling"][name] == attached[name]
        values = markets.xs(name, level="country").index.get_level_values("m")
        assert values.isna().sum() == missing
