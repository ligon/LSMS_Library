"""Check the fields that supply sample.strata in seven Asian waves (#1577)."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _dvc_cache_path, format_id, get_dataframe
from lsms_library.missing_codes import read_value_labels
from lsms_library.sampling import sampling_records


@pytest.mark.parametrize("country,wave,holds,variable", [
    ("Cambodia", "2019-20", "geographic-proxy", "s01q02 (hh_sec_1.dta)"),
    ("India", "1997-98", "native-label", "stratum (HHLIST.DTA)"),
    ("Iraq", "2006-07", "native-label", "xstrat (2007ihses00_cover_page.dta)"),
    ("Iraq", "2012", "native-code", "stratum (2012ihses00_cover_page.dta)"),
    ("Pakistan", "1991", "geographic-proxy", "province (REGIONS.DTA)"),
    ("Timor-Leste", "2001", "native-label", "strata (WEIGHT.DTA)"),
    ("Timor-Leste", "2007-08", "native-label", "strata (basicvars.dta)"),
])
def test_strata_record_describes_only_the_column(country, wave, holds, variable):
    record = sampling_records(country)[wave]
    assert record.strata_holds == holds
    assert record.served_strata["variable"] == variable
    assert record.served_strata["source_type"] == "derived-from-data"
    assert record.served_strata["confidence"] == "high"
    assert record.design_tag is None and not record.documented
    assert not record.get("panel")


INDIA_LABELS = {1: " B-qual", 2: "UP-qual", 3: " B-other", 4: "UP-other"}


def test_india_sample_formatter_is_not_a_wave_table():
    wave = ll.Country("India", preload_panel_ids=False)["1997-98"]
    assert "sample" in wave.features
    assert callable(wave.formatting_functions["sample"])
    # The ordinary mapping property masks a spurious dynamic table.
    assert isinstance(wave.mapping, dict)
    assert callable(wave.mapping["sample"])
    assert not hasattr(wave, "1997-98")
    for name in ("mapping", "1997-98"):
        assert name not in wave.features
        with pytest.raises(AttributeError):
            wave.__getattr__(name)


def test_india_maps_only_whitespace_on_the_four_household_labels():
    country = ll.Country("India", preload_panel_ids=False)
    table = country.categorical_mapping["strata"]
    expected = {label.strip(): label.strip() for label in INDIA_LABELS.values()}
    assert len(table) == len(expected)
    assert table.set_index("Alternate Spelling")["Preferred Label"].to_dict() == expected
    raw = pd.Series([*INDIA_LABELS.values(), "Phase I", "Unrelated", None], dtype="string")
    result = country._apply_categorical_mappings(pd.DataFrame({"strata": raw, "Region": raw}))
    assert result.strata.equals(raw.str.strip())
    assert result.Region.equals(raw)


def _read(path, key, *fields):
    # HHLIST and PSULIST need the legacy Stata reader's full read.
    columns = [key, *fields]
    legacy = path.name in {"HHLIST.DTA", "PSULIST.DTA"}
    frame = get_dataframe(path, convert_categoricals=False, missing_codes=False,
                          columns=None if legacy else columns)[columns]
    frame.index = frame.pop(key).map(format_id)
    assert frame.index.is_unique and not frame.index.hasnans
    return frame


def _binding(path, field):
    # Use the field's own assigned label set, including Stata 105 and 108.
    blob = _dvc_cache_path(path)
    assert blob is not None
    return read_value_labels(blob, fmt=".dta").get(field, {})


def _check_sample(country, wave, source, cluster, expected, rows, clusters, groups):
    sample = country.sample(waves=[wave]).xs(wave, level="t")
    assert len(source) == len(sample) == rows and sample.index.is_unique
    assert sample.index.isin(source.index).all()
    assert sample.v.nunique() == clusters and sample.strata.nunique() == groups
    # India's village is a float-valued myvar. Its returned text keeps ".0".
    villages = source[cluster]
    if country.name != "India":
        villages = villages.map(format_id)
    assert sample.v.astype("string").equals(villages.reindex(sample.index).astype("string"))
    assert sample.strata.astype("string").equals(
        expected.reindex(sample.index).astype("string"))
    return sample


@pytest.mark.requires_s3
def test_cambodia_province_alone_supplies_the_geographic_proxy():
    country = ll.Country("Cambodia")
    path = country["2019-20"].file_path / "Data" / "hh_sec_1.dta"
    raw = _read(path, "HHID", "s01q01", "s01q02", "s01q06b")
    labels = _binding(path, "s01q02")
    assert len(labels) == 25 and set(labels) - set(raw.s01q02) == {23}
    assert len(raw[["s01q02", "s01q06b"]].drop_duplicates()) == 45
    expected = raw.s01q02.map(labels)
    assert expected.notna().all()
    _check_sample(country, "2019-20", raw, "s01q01", expected, 1512, 252, 24)


@pytest.mark.requires_s3
def test_india_household_and_village_files_agree_only_on_codes():
    country = ll.Country("India")
    data = country["1997-98"].file_path / "Data"
    raw = _read(data / "HHLIST.DTA", "hhcode", "village", "stratum", "weight")
    villages = _read(data / "PSULIST.DTA", "village", "stratum")
    assert _binding(data / "HHLIST.DTA", "stratum") == INDIA_LABELS
    assert _binding(data / "PSULIST.DTA", "stratum") == {1: "Phase I", 2: "Phase II"}
    village = raw.village.map(format_id)
    assert village.nunique() == len(villages) == 120
    assert village.map(villages.stratum).eq(raw.stratum).all()
    assert villages.stratum.value_counts().to_dict() == {1: 12, 2: 18, 3: 45, 4: 45}
    assert raw.stratum.value_counts().to_dict() == {1: 360, 2: 542, 3: 674, 4: 675}
    labels = raw.stratum.map(INDIA_LABELS)
    assert labels.ne(labels.str.strip()).sum() == 1034
    # A direct wave call bypasses the Country post-read label mapper.
    wave = country["1997-98"].sample().xs("1997-98", level="t")
    assert wave.index.is_unique and len(wave) == len(raw)
    assert wave.strata.astype("string").equals(
        labels.str.strip().reindex(wave.index).astype("string"))
    assert wave.v.equals(raw.village.reindex(wave.index))
    for column in ("weight", "panel_weight"):
        assert wave[column].equals(raw.weight.reindex(wave.index))
    sample = _check_sample(country, "1997-98", raw, "village",
                           labels.str.strip(), 2251, 120, 4)
    assert "Rural" not in sample


@pytest.mark.requires_s3
def test_iraq_covers_change_from_attached_labels_to_bare_codes():
    country = ll.Country("Iraq")
    path = country["2006-07"].file_path / "Data" / "2007ihses00_cover_page.dta"
    raw = _read(path, "xhhkey", "xcluster", "xstrat")
    binding = _binding(path, "xstrat")
    assert len(binding) == 57
    labels = raw.xstrat.map(binding)
    assert labels.notna().all()
    assert labels.eq("sulaimaniya - urban center - extra").sum() == 92
    _check_sample(country, "2006-07", raw, "xcluster", labels, 17822, 2961, 57)

    path = country["2012"].file_path / "Data" / "2012ihses00_cover_page.dta"
    raw = _read(path, "questid", "cluster", "stratum")
    assert not _binding(path, "stratum")
    codes = raw.stratum.astype("int64").astype("string")
    sample = _check_sample(country, "2012", raw, "cluster", codes, 25146, 2828, 118)
    assert len(sample[["strata", "Rural"]].drop_duplicates()) == 232


@pytest.mark.requires_s3
def test_pakistan_province_codes_and_all_outer_join_blanks():
    country = ll.Country("Pakistan")
    data = country["1991"].file_path / "Data"
    cover = _read(data / "F00A.DTA", "hid", "clust")
    region = _read(data / "REGIONS.DTA", "hhcode", "province")
    assert not _binding(data / "REGIONS.DTA", "province")
    assert len(cover) == 4957 and len(region) == 4763
    assert len(cover.index.intersection(region.index)) == 4753
    assert region.province.notna().all() and cover.clust.notna().all()
    raw = cover.join(region, how="outer", validate="one_to_one")
    expected = raw.province.astype("Int64").astype("string")
    sample = _check_sample(country, "1991", raw, "clust", expected, 4967, 301, 4)
    assert sample.strata.isna().sum() == 204
    assert sample.strata.isna().equals(sample.Rural.isna())
    assert sample.v.isna().sum() == 10
    assert sample.loc[sample.v.isna(), "strata"].notna().all()
    missing = sample.loc[sample.strata.isna(), "v"]
    assert missing.nunique() == 115
    assert missing.isin(sample.loc[sample.strata.notna(), "v"]).sum() == 203


@pytest.mark.requires_s3
def test_timor_leste_cluster_then_household_stratum_labels():
    country = ll.Country("Timor-Leste")
    data = country["2001"].file_path / "Data"
    raw = _read(data / "S00.DTA", "identif", "id4")
    weights = _read(data / "WEIGHT.DTA", "id4", "strata")
    assert len(weights) == 300
    labels = weights.strata.map(_binding(data / "WEIGHT.DTA", "strata"))
    expected = raw.id4.map(format_id).map(labels)
    assert expected.value_counts().to_dict() == {
        "Dili": 378, "Baucau": 72, "Other urban": 252, "Rural": 1098,
    }
    _check_sample(country, "2001", raw, "id4", expected, 1800, 300, 4)

    path = country["2007-08"].file_path / "Data" / "basicvars.dta"
    raw = _read(path, "hh_id", "cluster", "strata", "urban", "region")
    expected = raw.strata.map(_binding(path, "strata"))
    assert expected.notna().all()
    assert len(raw[["region", "urban"]].drop_duplicates()) == 10
    assert len(raw[["region", "urban", "strata"]].drop_duplicates()) == 10
    assert raw.groupby("cluster").size().max() == 15
    _check_sample(country, "2007-08", raw, "cluster", expected, 4477, 300, 10)
