"""Check the source of sample.strata in six waves (#1577, ledger §2)."""

from pathlib import PurePosixPath

import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe


@pytest.mark.parametrize("country,wave,holds,field,file", [
    ("Guatemala", "2000", "geographic-proxy", "region", "CONSUMO5.DTA"),
    ("Guyana", "1992", "native-code", "STNO", "COVERN.dta"),
    ("Serbia", "2007", "geographic-proxy", "region2", "enumeration_district.dta"),
    ("Serbia and Montenegro", "2002", "native-label", "stratum", "2002 incomeconsumption.dta"),
    ("Serbia and Montenegro", "2003", "native-label", "stratum", "2003 incomeconsumption.dta"),
    ("South Africa", "1993", "geographic-proxy", "newprov", "STRATA2.dta"),
])
def test_column_record_identifies_the_declared_source(country, wave, holds, field, file):
    owner = ll.Country(country, preload_panel_ids=False)
    record = owner.sampling[wave]
    assert record.strata_holds == holds
    assert record.served_strata["variable"] == f"{field} ({file})"
    assert record.served_strata["source_type"] == "derived-from-data"
    assert record.served_strata["confidence"] == "high"
    assert record.design_tag is None and not record.documented
    assert record.panel is None and record.stratification is None
    sample = owner[wave].resources["sample"]
    sources = [sample[name] for name in sample.get("dfs", [])] or [sample]
    source, = [s for s in sources if "strata" in s["myvars"]]
    path = source["file"]
    if isinstance(path, list):
        path, = path
    assert PurePosixPath(path).name == file
    assert source["myvars"]["strata"] == field


def _composite(frame, *fields):
    # The files include zero-padded numeric parts in Serbia.
    parts = frame[list(fields)].astype("int64").astype("string")
    return parts.apply("-".join, axis=1)


def _compare(owner, wave, key, labels, rows, groups, clusters, mixed=0):
    sample = owner.sample(waves=[wave])
    assert sample.attrs["sampling"][owner.name][wave] == owner.sampling[wave]
    served = sample.xs(wave, level="t")
    expected = labels.astype("string").set_axis(key)
    assert len(expected) == len(served) == rows
    assert expected.index.is_unique and served.index.is_unique
    assert expected.notna().all() and expected.nunique() == groups
    assert expected.index.isin(served.index).all()
    assert served.strata.astype("string").equals(expected.reindex(served.index))
    assert served.v.notna().all() and served.v.nunique() == clusters
    assert served.groupby("v").strata.nunique().gt(1).sum() == mixed
    return served


@pytest.mark.requires_s3
def test_guatemala_strata_keep_only_the_administrative_region():
    owner = ll.Country("Guatemala")
    frame = get_dataframe(owner["2000"].file_path / "Data" / "CONSUMO5.DTA",
                          columns=["hogar", "region", "area", "estrato"], missing_codes=False)
    assert frame.groupby("region").area.nunique().eq(2).all()
    assert frame.groupby("region").estrato.nunique().eq(6).all()
    _compare(owner, "2000", frame.hogar.map(format_id), frame.region, 7276, 8, 1065)


@pytest.mark.requires_s3
def test_guyana_keeps_household_codes_within_mixed_segments():
    owner = ll.Country("Guyana")
    cover = get_dataframe(owner["1992"].file_path / "Data" / "COVERN.dta",
                          columns=["ED", "SN", "HH", "STNO"], missing_codes=False)
    key = _composite(cover, "ED", "SN", "HH")
    # The outer join to weights promotes the unlabelled integer to a float.
    codes = cover.STNO.astype("float64")
    assert set(codes) == set(range(1, 17))
    served = _compare(owner, "1992", key, codes, 1807, 16, 168, mixed=4)
    assert served.groupby("v").strata.transform("nunique").gt(1).sum() == 47
    assert served.weight.isna().sum() == 23


@pytest.mark.requires_s3
def test_serbia_uses_the_district_region_on_the_full_settlement_key():
    owner = ll.Country("Serbia")
    data = owner["2007"].file_path / "Data"
    district = ["opstina", "popkrug"]
    hh = get_dataframe(data / "domacinstva.dta", columns=[*district, "dom", "reg"],
                       missing_codes=False)
    ed = get_dataframe(data / "enumeration_district.dta", columns=[*district, "region2"],
                       missing_codes=False)
    assert ed.popkrug.nunique() == 328 and len(ed) == 510
    assert hh.reg.nunique() == 12
    joined = hh.merge(ed, on=district, how="left", validate="many_to_one")
    key = _composite(joined, *district, "dom")
    _compare(owner, "2007", key, joined.region2, 5557, 6, 510)


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave,rows,clusters,central", [
    ("2002", 6386, 618, 1156), ("2003", 2548, 301, 505),
])
def test_territorial_stratum_keeps_its_six_source_labels(wave, rows, clusters, central):
    owner = ll.Country("Serbia and Montenegro")
    path = owner[wave].file_path / "Data" / f"{wave} incomeconsumption.dta"
    frame = get_dataframe(path, columns=["mesto", "rbd", "stratum", "tip"], missing_codes=False)
    assert frame.stratum.eq("Šumadija and Pomoravlje").sum() == central
    assert len(frame[["stratum", "tip"]].drop_duplicates()) == 12
    key = _composite(frame, "mesto", "rbd")
    _compare(owner, wave, key, frame.stratum, rows, 6, clusters)


@pytest.mark.requires_s3
def test_south_africa_serves_the_nine_new_province_codes():
    owner = ll.Country("South Africa")
    frame = get_dataframe(owner["1993"].file_path / "Data" / "STRATA2.dta",
                          columns=["hhid", "newprov", "province"], missing_codes=False)
    assert frame.province.nunique() == 14
    assert len(frame[["province", "newprov"]].drop_duplicates()) == 21
    assert set(frame.newprov.astype("string")) == {str(k) for k in range(1, 10)}
    _compare(owner, "1993", frame.hhid.map(format_id), frame.newprov, 8809, 9, 355)
