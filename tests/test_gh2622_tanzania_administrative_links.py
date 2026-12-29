"""An explicit district comparison with a fixed map, independent of ordinary reads."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._.tanzania_councils import _council_rules, upd_council_names
from lsms_library.geography import _link_tanzania, _tanzania_tables, tanzania_admin_lookup
from lsms_library.paths import countries_root


PATH = countries_root() / "Tanzania" / "_" / "administrative_links.org"


def test_names_require_survey_period_region_code_and_spelling():
    rules = _council_rules()
    assert len(rules) == 101 and rules.index.is_unique
    years = ["2008-09", "2010-11", "2012-13", "2014-15", "2014-15",
             "2014-15", "2014-15", "2014-15", "2020-21"]
    names = pd.Series(["Arusha"] * 7 + ["Arumeru", "Arusha"], dtype="string")
    digits = pd.Series([3, 3, 3, 6, 3, 6, None, 6, 6], dtype="Int64")
    regions = pd.Series(["Arusha"] * 5 + ["Other"] + ["Arusha"] * 3)
    actual = upd_council_names(years, regions, digits, names)
    assert actual.tolist() == ["Arusha Urban"] * 3 + [
        "Arusha Rural", "Arusha", "Arusha", "Arusha", "Arumeru", "Arusha"]


@pytest.mark.parametrize("wave,region,digit,written,expected", [
    ("2012-13", "MTWARA", 2, "NEWARA", "Newala"),
    ("2012-13", "MTWARA", 2, "NGWALA", "Newala"),
    ("2012-13", "IRINGA", 5, "LUDEKIA", "Ludewa"),
    ("2012-13", "MOROGORO", 4, "MAHENGE/ULANGA", "Ulanga/Mahenge"),
    ("2012-13", "RUVUMA", 3, "MBINGA NYASA", "Mbinga (Nyasa)"),
    ("2014-15", "RUVUMA", 3, "MBINGA NYASA", "Mbinga (Nyasa)"),
    ("2014-15", "RUVUMA", 3, "MBINGA(NYASA)", "Mbinga (Nyasa)"),
])
def test_write_ins_are_scoped_to_the_reported_context(wave, region, digit, written, expected):
    # Only the first entry matches the wave, region and recorded digit together.
    waves = [wave, "2010-11", wave, wave, wave]
    regions = pd.Series([region, region, "OTHER", region, region])
    digits = pd.Series([digit, digit, digit, digit + 1, None], dtype="Int64")
    original = pd.Series([written] * 5, dtype="string")
    result = upd_council_names(waves, regions, digits, original)
    assert result.tolist() == [expected] + [written] * 4
    assert original.tolist() == [written] * 5


def test_ids_are_read_from_distinct_reference_fields():
    ref, links, withheld = _tanzania_tables(PATH)
    assert len(links) == 466 and len(withheld) == 38
    assert ref.loc["TZ5302", "adm2_pcode"] == "TZA.029.002"
    assert ref.loc["TZ5302", "adm1_srcid"] == "TZ53"
    assert ref.loc["TZ2609", "adm2_name"] == "Momba"
    assert ref.loc["TZ2605", "adm2_name"] == "Ileje"
    assert links.loc[("Late", 26, 265, "Songwe", "Momba"), "adm2_srcid"] == "TZ2609"
    assert links.loc[("Early", 2, 3, "Arusha", "Arusha Urban"), "adm2_srcid"] == "TZ0203"
    assert links.loc[("Refresh", 2, 6, "Arusha", "Arusha Rural"), "adm2_srcid"] == "TZ0206"


def test_keep_selected_cover_but_withhold_unknown_or_rejected_codes_and_splits():
    index = pd.MultiIndex.from_product([["2012-13"], range(9)], names=["t", "v"])
    info = pd.DataFrame(dict(Region="Arusha", District="Arusha Urban",
                             RegionCode=2, DistrictCode=3, CodesDisagree=False,
                             CodeNotTrusted=False, AddressWithheld=False), index=index)
    for i, flag in enumerate(["CodesDisagree", "CodeNotTrusted", "AddressWithheld"], 1):
        info.loc[("2012-13", i), flag] = True
    info.loc[("2012-13", 4), ["DistrictCode", "District"]] = [2, "Arumeru"]
    info.loc[("2012-13", 5), "District"] = "Arusha"
    info.loc[("2012-13", 6), "District"] = None
    info.loc[("2012-13", 7), "DistrictCode"] = None
    info.loc[("2012-13", 8), "RegionCode"] = 52
    got = _link_tanzania(info, PATH)
    assert got.index.equals(index)
    assert got.MapStatus.tolist() == [
        "candidate", "candidate", "untrusted code", "old address withheld",
        "ambiguous predecessor", "unverified code or name", "missing name", "missing code",
        "unverified code or name",
    ]
    assert got.adm2_srcid.iloc[:2].tolist() == ["TZ0203", "TZ0203"]
    assert got.CodesDisagree.tolist() == [False, True] + [False] * 7
    assert got.iloc[2:].filter(regex="^adm").isna().all(axis=None)


def test_unrelated_country_or_table_errors_before_a_build():
    with pytest.raises(ValueError, match="Tanzania"):
        tanzania_admin_lookup(ll.Country("Uganda"), "cluster_features")
    with pytest.raises(ValueError, match="cluster_features"):
        tanzania_admin_lookup(ll.Country("Tanzania"), "sample")


def test_lookup_rejects_pooled_frames_in_either_argument():
    pooled = pd.DataFrame({"country": ["Tanzania", "Uganda"]}).set_index("country")
    with pytest.raises(ValueError, match="Tanzania"):
        tanzania_admin_lookup(pooled, "cluster_features")
    with pytest.raises(ValueError, match="cluster_features"):
        tanzania_admin_lookup(ll.Country("Tanzania"), pooled)


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", ["cluster_features", "household_residence"])
def test_map_preserves_country_rows_and_distinguishes_changes(table):
    tz = ll.Country("Tanzania")
    sampled = table == "cluster_features"
    frame = getattr(tz, table)()
    got = tanzania_admin_lookup(tz, table)
    assert got.index.equals(frame.index) and got.index.names == frame.index.names
    assert got.MapStatus.notna().all()
    assert got.District.equals(frame["District" if sampled else "ResidenceDistrict"].astype("string"))
    assert got.District.ne(got.BaseDistrict).sum() == (163 if sampled else 1303)
    assert got.CodeNotTrusted.sum() == (3 if sampled else 16)
    assert got.CodesDisagree.sum() == (73 if sampled else 0)
    assert got.AddressWithheld.sum() == (0 if sampled else 89)
    assert got.adm2_srcid.notna().sum() == (2303 if sampled else 18156)
    assert (got.CodesDisagree & got.adm2_srcid.notna()).sum() == (59 if sampled else 0)
    assert not {"RegionCode", "DistrictCode", "adm2_srcid", "adm2_pcode"}.intersection(frame)
    keys = got.filter(regex="^adm[12]_")
    assert len(keys.columns) == 6
    assert keys.notna().all(axis=1).equals(got.MapStatus.eq("candidate").astype(bool))
    assert keys.loc[~got.MapStatus.eq("candidate")].isna().all(axis=None)
    if sampled:
        joined = tz.sample().reset_index().merge(
            got.reset_index(), on=["t", "v"], how="left", validate="many_to_one")
        linked = joined.adm2_srcid.notna()
        assert len(joined) == 22433 and linked.sum() == 21525
        assert joined.CodesDisagree.sum() == 654
        assert (linked & joined.CodesDisagree.eq(True)).sum() == 514
        assert (joined.MapBasis.eq("new parent") & linked).any()
        assert joined.MapStatus.eq("ambiguous predecessor").sum() == 503
        assert joined.MapStatus.isna().sum() == 102
        unlinked = joined.loc[joined.MapStatus.isna()]
        absent = unlinked.loc[unlinked.v.isna()]
        unmatched = unlinked.loc[unlinked.v.notna()]
        assert len(absent) == 59 and absent.t.eq("2014-15").all()
        assert len(unmatched) == 43 and unmatched.t.eq("2019-20").all()
        assert unmatched.v.nunique() == 32
    for wave in tz.waves:
        partial = tanzania_admin_lookup(tz, table, waves=[wave])
        expected = got.loc[got.index.get_level_values("t") == wave]
        if expected.empty:
            assert partial.empty and set(partial) == set(expected)
        else:
            pd.testing.assert_frame_equal(partial, expected)


@pytest.mark.requires_s3
def test_write_ins_preserve_source_codes_names_and_compound_answers():
    tz = ll.Country("Tanzania")
    homes = tanzania_admin_lookup(tz, "household_residence").reset_index()
    # Counts refer to interviewed households, irrespective of panel descendants.
    for raw, wave, region, digit, name, count, link in [
        ("NEWARA", "2012-13", 9, 2, "Newala", 2, "TZ0902"),
        ("NGWALA", "2012-13", 9, 2, "Newala", 1, "TZ0902"),
        ("LUDEKIA", "2012-13", 11, 5, "Ludewa", 1, "TZ2205"),
        ("MBINGA NYASA", "2012-13", 10, 3, "Mbinga (Nyasa)", 3, None),
        ("MBINGA NYASA", "2014-15", 10, 3, "Mbinga (Nyasa)", 1, None),
        ("MBINGA(NYASA)", "2014-15", 10, 3, "Mbinga (Nyasa)", 3, None),
        ("MBINGA (NYASA)", "2014-15", 10, 3, "Mbinga (Nyasa)", 4, None),
        ("MAHENGE/ULANGA", "2012-13", 5, 4, "Ulanga/Mahenge", 1, None),
        ("ULANGA/MAHENGE", "2012-13", 5, 4, "Ulanga/Mahenge", 1, None),
        ("MFINDI", "2014-15", 11, 2, "Mfindi", 1, None),
        ("SONGEA (V)", "2014-15", 10, 2, "Songea Rural", 2, "TZ1002"),
    ]:
        selected = homes.loc[homes.t.eq(wave) & homes.ReportedDistrict.eq(raw)]
        assert len(selected) == count
        assert selected.SourceDistrict.tolist() == ["ha_02_1"] * count
        assert selected.RegionCode.tolist() == [region] * count
        assert selected.DistrictCode.tolist() == [digit] * count
        assert selected.District.tolist() == [name] * count
        if link is None:
            assert selected.MapStatus.tolist() == ["unverified code or name"] * count
            assert selected.filter(regex="^adm").isna().all(axis=None)
        else:
            assert selected.adm2_srcid.tolist() == [link] * count

    compound = homes[homes.District.isin(["Mbinga (Nyasa)", "Ulanga/Mahenge"])]
    assert len(compound) == 13 and compound.adm2_srcid.isna().all()
    for name, count in [("Mbinga", 156), ("Nyasa", 35)]:
        unchanged = homes.loc[homes.BaseDistrict.eq(name)]
        assert len(unchanged) == count and unchanged.District.tolist() == [name] * count


@pytest.mark.requires_s3
def test_mbarali_and_mbalali_keep_period_specific_names_despite_a_shared_map_candidate():
    tz = ll.Country("Tanzania")
    for table, early, late in [("cluster_features", 6, 4), ("household_residence", 42, 34)]:
        lookup = tanzania_admin_lookup(tz, table)
        for name, code, count in [("Mbarali", 7, early), ("Mbalali", 127, late)]:
            subset = lookup.loc[lookup.BaseDistrict.eq(name)]
            assert len(subset) == count
            assert subset.RegionCode.tolist() == [12] * count
            assert subset.DistrictCode.tolist() == [code] * count
            assert subset.District.tolist() == [name] * count
            assert subset.adm2_srcid.tolist() == ["TZ1207"] * count


@pytest.mark.requires_s3
def test_keep_reported_parents_and_the_missing_district_in_feature():
    frame = ll.Feature("cluster_features")(["Tanzania"])
    groups = frame.groupby(
        ["country", "t", "Region", "District"], dropna=False, observed=True
    ).size()
    assert groups.sum() == len(frame) == 2387
    assert frame.District.isna().sum() == 1
    assert frame.groupby(level="t", observed=True).Region.nunique().sort_index().tolist() == [
        26, 26, 26, 30, 28, 31
    ]
    places = frame[["Region", "District"]].dropna()
    assert places.District.nunique() == 190
    assert len(places.drop_duplicates()) == 197
    pooled = places.groupby("District", observed=True).Region.nunique()
    assert set(pooled[pooled > 1].index) == {
        "Bariadi", "Bukombe", "Geita", "Ludewa", "Maswa", "Mbozi", "Meatu"
    }
    parents = places.groupby(["country", "t", "District"], observed=True).Region.nunique()
    assert parents[parents > 1].to_dict() == {("Tanzania", "2020-21", "Mbozi"): 2}
    latest = places.xs("2020-21", level="t")
    counts = latest.loc[latest.District.eq("Mbozi"), "Region"].value_counts()
    assert counts[counts > 0].to_dict() == {"Mbeya": 2, "Songwe": 1}


@pytest.mark.requires_s3
def test_arusha_urban_uses_the_confirmed_code_including_rural_interviews():
    tz = ll.Country("Tanzania")
    early = tz.waves[:3]
    areas = tanzania_admin_lookup(tz, "cluster_features", waves=early)
    s = tz.sample(waves=early).reset_index().merge(
        areas.reset_index(), on=["t", "v"], how="left", validate="many_to_one")
    hit = s[s.RegionCode.eq(2) & s.DistrictCode.eq(3)]
    assert hit.groupby("t", observed=True).size().tolist() == [32, 33, 34]
    assert hit.District.eq("Arusha Urban").all()
    assert hit.adm2_srcid.notna().all() and hit.adm2_srcid.eq("TZ0203").all()
    assert hit.adm2_pcode.eq("TZA.002.003").all()
    rural = tz.cluster_features(waves=early).Rural
    attached = hit.join(rural.rename("ClusterRural"), on=["t", "v"])
    for column, rural in [("ClusterRural", 24), ("Rural", 26)]:
        settlement = attached[column].astype("string").str.lower()
        assert settlement.value_counts().to_dict() == {"rural": rural, "urban": 99 - rural}
