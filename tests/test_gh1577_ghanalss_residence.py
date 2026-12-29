"""GLSS4 has different code lists for residence and birthplace (GH #1577)."""
from importlib import import_module

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.sampling import sampling_records


@pytest.mark.parametrize("wave,source,pair", [
    ("1991-92", "POV_GH.DTA", ["Eastern", "Volta"]),
    ("1998-99", "SEC0A.DTA", ["Volta", "Eastern"]),
])
def test_region_proxy_and_birthplace_use_their_own_codes(wave, source, pair):
    record = sampling_records("GhanaLSS")[wave]
    assert record.strata_holds == "geographic-proxy"
    assert record.served_strata["variable"] == f"region ({source})"
    assert record.design_tag is None and not record.documented
    assert record["panel"]["household_continuity"] == "independent"

    mapping = import_module(f"lsms_library.countries.GhanaLSS.{wave}._.mapping")
    for decode in (mapping.Region, mapping.strata):
        assert [decode(k) for k in (4, 5, 9, 10)] == pair + ["Upper West", "Upper East"]
    assert [mapping.Birthplace(k) for k in (4, 5, 9, 10, 11)] == [
        "Eastern", "Volta", "Upper West", "Upper East", "Foreign Country"]
    if wave == "1998-99":
        assert pd.isna(mapping.Region(11))
        assert pd.isna(mapping.strata(11))


def _households(source):
    return source.clust.map(format_id) + source.nh.map(lambda n: format_id(n, zeropadding=2))


@pytest.mark.requires_s3
def test_glss4_residence_reproduces_both_report_tables():
    """GLSS4 main report PDF pp. 106 and 124, households and weighted persons."""
    owner = ll.Country("GhanaLSS")
    wave = "1998-99"
    sample = owner.sample(waves=[wave]).xs(wave, level="t")
    clusters = owner.cluster_features(waves=[wave]).xs(wave, level="t")
    assert len(clusters) == 300 and clusters.index.is_unique
    assert sample.strata.notna().all() and set(sample.v) == set(clusters.index)
    assert sample.v.map(clusters.Region).eq(sample.strata).all()

    source = get_dataframe(
        owner[wave].file_path / "Data" / "POV_GH.DTA", convert_categoricals=False,
        columns=["clust", "nh", "region", "hhsize", "weight"], missing_codes=False)
    source.index = _households(source)
    assert len(source) == len(sample) == 5998
    assert source.index.is_unique and sample.index.is_unique
    source = source.reindex(sample.index)
    assert source.notna().all().all()
    assert source.clust.map(format_id).eq(sample.v).all()
    assert source.region.groupby(sample.strata).nunique().eq(1).all()
    assert sample.strata.groupby(source.region).nunique().eq(1).all()
    persons = source.hhsize * source.weight
    counts = persons.groupby(sample.strata).agg(["size", "sum"]).round()
    assert {name: (n, people) for name, n, people in counts.itertuples()} == {
        "Western": (639, 3002), "Central": (700, 2311), "Greater Accra": (859, 3070),
        "Volta": (640, 3011), "Eastern": (820, 3213), "Ashanti": (1060, 4347),
        "Brong Ahafo": (540, 2251), "Northern": (360, 2647),
        "Upper West": (120, 836), "Upper East": (260, 1169),
    }


@pytest.mark.requires_s3
def test_glss4_birthplaces_keep_the_section_one_order():
    owner = ll.Country("GhanaLSS")
    wave = "1998-99"
    roster = owner.household_roster(waves=[wave]).xs(wave, level="t")
    source = get_dataframe(
        owner[wave].file_path / "Data" / "SEC1.DTA", convert_categoricals=False,
        columns=["clust", "nh", "pid", "s1q10"], missing_codes=False)
    source.index = pd.MultiIndex.from_arrays(
        [_households(source), source.clust.map(format_id), source.pid.map(format_id)],
        names=["i", "v", "pid"])
    assert source.index.is_unique and roster.index.is_unique
    assert len(roster) == len(source) == 26411
    roster = roster.reorder_levels(source.index.names)
    assert source.index.difference(roster.index).empty
    codes = source.s1q10.reindex(roster.index)
    assert codes.isin([4, 5]).sum() == 7227
    # Section 1, column 10 of the GLSS4 household questionnaire (PDF p. 7).
    names = ["Western", "Central", "Greater Accra", "Eastern", "Volta", "Ashanti",
             "Brong Ahafo", "Northern", "Upper West", "Upper East", "Foreign Country"]
    expected = codes.map(dict(enumerate(names, 1)))
    assert roster.Birthplace.astype("string").equals(expected.astype("string"))
