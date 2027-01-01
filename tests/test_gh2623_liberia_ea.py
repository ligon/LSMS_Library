"""Liberia NHFS household and market assignments by full enumeration area (GH #2623)."""

import numpy as np
import pytest

from lsms_library import Country, Feature
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import legacy_locality

WAVE = "2018-19"
COVER = "Household/sect1_public.dta"


def test_full_ea_is_formatted_on_both_routes():
    """The cluster index and the ordinary sample column must be directly joinable."""
    wave = Country("Liberia", preload_panel_ids=False)[WAVE]
    for table, role in [("sample", "myvars"), ("cluster_features", "idxvars")]:
        spec = wave.column_mapping(table, wave.resources[table])["../Data/" + COVER]
        column = spec[role]["v"]
        assert isinstance(column, tuple)
        field, formatter = column
        assert field == "ea_unique"
        assert formatter(9876543210.0) == format_id(9876543210.0)


@pytest.fixture(scope="module")
def cover():
    source = get_dataframe(
        countries_root() / "Liberia" / WAVE / "Data" / COVER,
        columns=["hhid", "ea_unique", "region", "county_code", "locality", "hhweight"],
    )
    source = source.set_index(source.hhid.map(format_id), verify_integrity=True)
    source["v"] = source.ea_unique.map(format_id)
    source["Rural"] = source.locality.astype("string").str.title()
    return source.rename(columns={"region": "Region", "county_code": "District"})


def _same(a, b):
    left = a.astype("string").reset_index(drop=True)
    right = b.astype("string").reset_index(drop=True)
    return left.equals(right)


@pytest.mark.requires_s3
def test_preserve_households_for_the_grain_audit(cover):
    raw = Country("Liberia")[WAVE].grab_data("cluster_features").reset_index()
    assert len(raw) == len(cover) == 2986
    assert raw.i.is_unique and raw.i.isin(cover.index).all()
    assert _same(raw.v, raw.i.map(cover.v))
    areas = raw.groupby("v", observed=True, dropna=False)
    assert areas.ngroups == 250
    assert areas.size().between(10, 13).all()
    assert areas[["Region", "District", "Rural"]].nunique(dropna=False).eq(1).all().all()


@pytest.mark.requires_s3
def test_sample_and_legacy_locality_include_every_ea(cover):
    country = Country("Liberia")
    clusters = country.cluster_features().xs(WAVE, level="t")
    sample = country.sample().xs(WAVE, level="t")
    assert len(sample) == 2986 and sample.index.is_unique and sample.index.isin(cover.index).all()
    answers = cover.loc[sample.index]
    assert _same(sample.v, answers.v)
    assert sample.v.notna().all() and sample.v.isin(clusters.index).all()
    assert sample.v.nunique() == len(clusters) == 250
    assert (clusters.Region.nunique(), clusters.District.nunique()) == (5, 15)
    for field in ["Region", "District", "Rural"]:
        assert _same(sample.v.map(clusters[field]), answers[field])
    assert np.allclose(sample.weight, answers.hhweight / answers.hhweight.astype(float).mean())
    assert "strata" not in sample or sample.strata.isna().all()

    loc = legacy_locality(country).xs(WAVE, level="t").reset_index().set_index("i")
    assert len(loc) == len(sample) and loc.index.is_unique
    assert _same(loc.Parish, loc.index.to_series().map(cover.v))
    assert _same(loc.m, loc.index.to_series().map(cover.Region))


@pytest.mark.requires_s3
@pytest.mark.parametrize("table, rows", [("sample", 2986), ("household_roster", 12263)])
def test_markets_match_each_household_cover(cover, table, rows):
    """Check a cached route too. A nonmissing market alone hid the old collision."""
    country = Country("Liberia")
    original = getattr(country, table)().xs(WAVE, level="t").reset_index()
    identity = ["i", "pid"] if table == "household_roster" else ["i"]
    expected = original.set_index(identity).index.sort_values()
    assert len(expected) == rows
    assert _same(original.v, original.i.map(cover.v))
    for field in ["Region", "District", "Rural"]:
        local = getattr(country, table)(market=field)
        pooled = Feature(table)(["Liberia"], market=field).xs("Liberia", level="country")
        for served in [local, pooled]:
            x = served.xs(WAVE, level="t").reset_index()
            assert x.set_index(identity).index.sort_values().equals(expected)
            assert x.m.notna().all() and _same(x.m, x.i.map(cover[field]))
