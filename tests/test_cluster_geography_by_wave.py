"""The wave-specific geography examples in the Feature guide."""

import pytest

import lsms_library as ll
from lsms_library.country import grain_reports


CILSS = ("1985-86", "1986-87", "1987-88", "1988-89")
EHCVM = ("2018-19", "2021-22")
CATEGORIES = {
    "1: ABIDJAN": "Urban",
    "2: OTHER CITIES": "Urban",
    "3: EAST FOREST": "Rural",
    "4: WEST FOREST": "Rural",
    "5: SAVANNA": "Rural",
}


def test_cotedivoire_changes_from_one_field_to_two():
    country = ll.Country("CotedIvoire", preload_panel_ids=False)
    for t in CILSS:
        specs = country[t].resources
        cluster, sample = specs["cluster_features"], specs["sample"]
        assert cluster["file"] == sample["file"] == f"../Data/WEIGHT{t[2:4]}.DAT"
        assert cluster["myvars"]["Region"] == sample["myvars"]["strata"] == "REGION"
        for table in cluster, sample:
            assert table["myvars"]["Rural"] == ["REGION", {"mapping": CATEGORIES}]

    for t, path in zip(EHCVM, ("Menage/s00_me_CIV2018.dta", "s00_me_civ2021.dta")):
        specs = country[t].resources
        cluster, cover = specs["cluster_features"], specs["sample"]["df_cover"]
        if t == "2018-19":
            cluster = cluster["df_main"]
        assert cluster["file"] == cover["file"] == path
        assert cluster["myvars"]["Region"] == "s00q01"
        assert cover["myvars"]["strata"][:2] == ["s00q01", "s00q04"]
        for table in cluster, cover:
            assert table["myvars"]["Rural"][0] == "s00q04"


@pytest.mark.parametrize("wave,file,rural", [
    ("2001", "WEIGHT.DTA", "urbrural"),
    ("2007-08", "basicvars.dta", "urban"),
])
def test_timor_leste_region_is_separate_from_strata(wave, file, rural):
    specs = ll.Country("Timor-Leste", preload_panel_ids=False)[wave].resources
    cluster, sample = specs["cluster_features"], specs["sample"]
    if wave == "2001":
        sample = sample["df_weights"]
    assert cluster["file"] == [sample["file"]] == [f"../Data/{file}"]
    assert cluster["myvars"]["Region"] == "region"
    assert cluster["myvars"]["Rural"][0] == rural
    assert sample["myvars"]["strata"] == "strata"


def test_azerbaijan_supplies_both_geographies_on_the_population_point_file():
    spec = ll.Country("Azerbaijan", preload_panel_ids=False)["1995"].resources["cluster_features"]
    assert spec["df_geo"]["file"] == "../Data/PP.dta"
    assert spec["df_geo"]["myvars"]["Region"] == "zone"
    assert spec["df_geo"]["myvars"]["District"] == "raion"
    assert spec["df_inout"]["file"] == "../Data/APP1.dta"
    assert spec["df_inout"]["myvars"]["Rural"][0] == "inout"


@pytest.fixture(scope="module")
def clusters():
    countries = ["CotedIvoire", "Albania", "Timor-Leste", "Azerbaijan", "India"]
    return ll.Feature("cluster_features")(countries)


@pytest.mark.requires_s3
def test_count_regions_within_waves_even_without_rural_answers(clusters):
    by_wave = clusters.groupby(["country", "t"], observed=True).Region.nunique()
    assert by_wave.to_dict() == {
        **{("CotedIvoire", t): 5 for t in CILSS},
        **{("CotedIvoire", t): 33 for t in EHCVM},
        ("Albania", "2002"): 36, ("Albania", "2003"): 16,
        ("Albania", "2004"): 36, ("Albania", "2005"): 4,
        ("Timor-Leste", "2001"): 3, ("Timor-Leste", "2007-08"): 5,
        ("Azerbaijan", "1995"): 8, ("India", "1997-98"): 2,
    }
    keys = ["country", "t", "Region", "District"]
    areas = clusters.groupby(keys, observed=True, dropna=False).size()
    assert areas.sum() == len(clusters) == 5280
    india = clusters.xs("India", level="country")
    assert india.District.nunique() == 25
    counts = india.groupby("Region", observed=True).Rural.count()
    assert counts.count() == 2 and counts.sum() == 0


@pytest.mark.requires_s3
def test_district_codes_collide_with_stratum_codes_in_albania(clusters):
    frame = clusters.xs("Albania", level="country")
    assert frame.Region.nunique() == 76
    a, b, c, d = (frame.xs(str(y), level="t") for y in range(2002, 2006))
    assert [len(a), len(b), len(c), len(d)] == [450, 449, 448, 480]
    assert b.Rural.count() == c.Rural.count() == 0
    assert len(set(a.Region) & set(b.Region)) == 16
    assert a.Region.isin(b.Region).sum() == 194 and b.Region.isin(a.Region).sum() == 449
    assert "TIRANE" in set(c.Region)
    assert set(d.Region) == {"Central", "Coastal", "Mountain", "Tirana"}


@pytest.mark.requires_s3
def test_timor_leste_keeps_both_sets_of_region_codes(clusters):
    frame = clusters.xs("Timor-Leste", level="country")
    assert frame.groupby(["t", "Region"], observed=True).size().to_dict() == {
        ("2001", "C"): 165, ("2001", "E"): 78, ("2001", "W"): 57,
        ("2007-08", "R1"): 60, ("2007-08", "R2"): 60, ("2007-08", "R3"): 72,
        ("2007-08", "R4"): 60, ("2007-08", "R5"): 48,
    }


@pytest.mark.requires_s3
def test_azerbaijan_district_codes_can_recur_in_another_zone(clusters):
    frame = clusters.xs("Azerbaijan", level="country")
    assert frame.District.count() == frame.Region.count() == len(frame) == 168
    assert frame.District.nunique() == 68
    zones = frame.groupby("District", observed=True).Region.nunique()
    assert set(zones.index[zones.gt(1)]) == {"20", "57"}


@pytest.mark.requires_s3
def test_cotedivoire_cluster_geography_and_household_markets(clusters):
    frame = clusters.xs("CotedIvoire", level="country")
    assert len(frame) == 2565 and frame.Region.nunique() == 38
    early = frame.loc[frame.index.get_level_values("t").isin(CILSS)]
    assert early.groupby("Region", observed=True).size().to_dict() == dict(
        zip(CATEGORIES, (83, 99, 85, 55, 78))
    )
    assert early.Region.map(CATEGORIES).eq(early.Rural).sum() == 400
    first, second = (frame.xs(t, level="t").Region for t in EHCVM)
    assert first.reindex(second.index).eq(second).sum() == 1081

    sample = ll.Feature("sample")(["CotedIvoire"])
    markets = ll.Feature("sample")(["CotedIvoire"], market="Region")
    assert len(markets) == len(sample) == 32345
    columns = ["Rural", "strata", "weight", "panel_weight"]
    unchanged = markets.droplevel("m")[columns].sort_index()
    assert unchanged.equals(sample[columns].sort_index())
    for t in CILSS + EHCVM:
        cluster = frame.xs(t, level="t")
        household = sample.xs(t, level="t")
        labels = markets.xs(t, level="t").reset_index("m").m
        expected = household.v.map(cluster.Region)
        assert labels.notna().all() and labels.eq(expected.reindex(labels.index)).all()
        if t in CILSS:
            assert len(cluster) == 100 and labels.nunique() == 5
            assert labels.eq(household.strata.reindex(labels.index)).all()
            continue

        assert len(cluster) == (1084 if t == "2018-19" else 1081)
        assert len(household) == (12992 if t == "2018-19" else 12965)
        assert labels.nunique() == 33 and household.strata.nunique() == 66
        assert cluster.groupby("Region", observed=True).Rural.nunique().eq(2).sum() == 33
        capital = cluster.Region.str.contains("ABIDJAN", regex=False)
        assert cluster.Region[capital].nunique() == 1
        assert (capital & cluster.Rural.eq("Rural")).sum() == 3
        in_capital = expected.str.contains("ABIDJAN", regex=False)
        assert (in_capital & household.Rural.eq("Rural")).sum() == 36


@pytest.mark.requires_s3
def test_cotedivoire_keeps_both_strata_in_the_mixed_cluster(clusters):
    frame = clusters.xs("CotedIvoire", level="country")
    sample = ll.Feature("sample")(["CotedIvoire"])
    for t in EHCVM:
        s = sample.xs(t, level="t")
        selected = s.v.map(frame.xs(t, level="t").Rural)
        assert selected.notna().all() and s.Rural.notna().all()
        mixed = s.groupby("v", observed=True).Rural.transform("nunique").gt(1)
        if t == "2018-19":
            assert mixed.sum() == 12 and s.v[mixed].nunique() == 1
            assert s.strata[mixed].nunique() == 2
            assert s.Rural[mixed].eq("Rural").sum() == 11
            assert s.Rural[mixed].eq("Urban").sum() == 1
            assert selected[mixed].eq("Rural").sum() == 12
            assert s.Rural.ne(selected).sum() == 1
        else:
            assert not mixed.any() and s.Rural.eq(selected).all()
    reports = grain_reports("CotedIvoire", "cluster_features")
    assert any(r["destroyed"] == 11 and r["conflicting_groups"] == 1 for r in reports)
