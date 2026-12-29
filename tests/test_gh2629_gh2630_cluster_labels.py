"""Cover-page warnings and the answers behind cluster_features (#2629, #2630).

Fixtures exercise the real Stata read, including projection. Held-file checks
compare responses in place and report only aggregate differences.
"""
import struct
import warnings
from collections import defaultdict

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root


STAFF = ["hh_a22", "hh_a23", "hh_a37", "hh_a40"]
GEO = ["ea_id", "region", "district", "reside"]
EACI = ["s0q01", "s0q02", "s0q04"]


def _cluster(country, wave):
    path = countries_root() / country / wave / "_" / "data_info.yml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))["cluster_features"]


@pytest.mark.parametrize("wave,year,key", [
    ("2016-17", "16", "y3_hhid"),
    ("2019-20", "19", "y4_hhid"),
])
def test_malawi_cluster_cover_inputs(wave, year, key):
    block = _cluster("Malawi", wave)
    assert block["dfs"] == ["df_main", "df_geo"]
    main = block["df_main"]
    cross, panel = main["file"]
    assert cross == "Cross_Sectional/hh_mod_a_filt.dta"
    assert main["idxvars"] == {
        "i": ["case_id", {"mapping": "cs_i"}],
        "v": ["ea_id", {"mapping": "cs_i"}],
    }
    assert panel[f"Panel/hh_mod_a_filt_{year}.dta"] == {
        "i": key, "v": "ea_id",
        "_ihps_baseline_status": ["dist_to_IHS3location", {"mapping": "ihps_baseline_status"}],
    }
    # In 2016-17 the region spelling table is also applied at extraction.
    fields = {k: v[0] if isinstance(v, list) else v for k, v in main["myvars"].items()}
    assert fields == {"Region": "region", "District": "district", "Rural": "reside"}
    assert set(block["df_geo"]["myvars"]) == {"Latitude", "Longitude"}


def test_mali_cluster_cover_inputs():
    block = _cluster("Mali", "2017-18")
    assert block["dfs"] == ["df_main", "df_geo"]
    main = block["df_main"]
    assert main["file"] == "eaci17_s00p1.dta"
    assert main["idxvars"] == {"v": "grappe"}
    assert set(main["myvars"]) == {"Region", "Rural"}
    assert main["myvars"]["Region"] == "s0q01"
    rural = main["myvars"]["Rural"]
    assert (rural[0] if isinstance(rural, list) else rural) == "s0q04"
    assert block["df_geo"]["file"] == "eaci_geovariables_2017.dta"
    assert set(block["df_geo"]["myvars"]) == {"Latitude", "Longitude"}


def _dictionaries(path):
    """Inspect metadata on the local file already read by get_dataframe.

    categories_only omits both an unassigned field and an absent set.
    Follow from_dta's public/private attribute change across pandas versions.
    """
    with lt.local_source_only(path) as source, pd.io.stata.StataReader(source.path) as reader:
        variables = reader.variable_labels()
        refs = reader.lbllist if hasattr(reader, "lbllist") else reader._lbllist
        return dict(zip(variables, refs, strict=True)), reader.value_labels()


def _staff_check(path, fields, missing_sets, rows):
    raw = lt.get_dataframe(path, columns=fields, convert_categoricals=False, missing_codes=False)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        cover = lt.get_dataframe(path, columns=fields + GEO)
    decoded = cover[fields]
    sizes = len(raw), len(decoded)
    assert sizes == (rows, rows)
    for frame in (raw, decoded):
        assert all(pd.api.types.is_numeric_dtype(dtype) for dtype in frame.dtypes)
    changed_masks = raw.isna().ne(decoded.isna()).sum().sum()
    changed_values = (raw.ne(decoded) & raw.notna()).sum().sum()
    assert changed_masks == changed_values == 0

    assigned, labels = _dictionaries(path)
    for field in fields:
        if field in missing_sets:
            absent = assigned[field] == field and field not in labels
            assert absent, field
        else:
            assert not assigned[field]

    # The usual decoder opens every dictionary before selecting columns (#2030).
    with warnings.catch_warnings(record=True) as projected:
        warnings.simplefilter("always")
        geography = lt.get_dataframe(path, columns=GEO)
    same_geography = geography.equals(cover[GEO])
    assert same_geography
    for records in (caught, projected):
        messages = [str(w.message) for w in records if issubclass(w.category, RuntimeWarning)
                    and "Issue with categorical mapping" in str(w.message)]
        warned = {field for field in STAFF + GEO if any(field in m for m in messages)}
        assert warned == set(missing_sets)
    return geography


def test_missing_staff_set_and_unassigned_field_keep_numbers_and_blanks(tmp_path):
    path = tmp_path / "cover.dta"
    frame = pd.DataFrame({**{col: [1, 2, 1] for col in GEO},
                          "hh_a22": [1.0, None, 2.0], "hh_a23": [None, 2.0, 1.0]})
    frame.to_stata(path, version=118, write_index=False,
                   value_labels={"hh_a22": {1: "one", 2: "two"}, "region": {1: "A", 2: "B"}})
    # Rename only the dictionary. The assignment still points to hh_a22.
    head, tag, labels = path.read_bytes().partition(b"<value_labels>")
    assert tag and labels.count(b"hh_a22") == 1
    path.write_bytes(head + tag + labels.replace(b"hh_a22", b"unused"))
    geography = _staff_check(path, STAFF[:2], STAFF[:1], len(frame))
    assert geography.region.tolist() == ["A", "B", "A"]


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave,cover,rows", [
    ("2016-17", "Panel/hh_mod_a_filt_16.dta", 2508),
    ("2016-17", "Cross_Sectional/hh_mod_a_filt.dta", 12447),
    ("2019-20", "Panel/hh_mod_a_filt_19.dta", 3178),
    ("2019-20", "Cross_Sectional/hh_mod_a_filt.dta", 11434),
])
def test_malawi_staff_responses(wave, cover, rows):
    fields = STAFF if cover.startswith("Panel/") else STAFF[:2]
    unassigned = wave == "2016-17" and cover.startswith("Cross_Sectional/")
    path = countries_root() / "Malawi" / wave / "Data" / cover
    _staff_check(path, fields, [] if unassigned else fields, rows)


def _non_utf8_codes(path):
    """Identify the affected entries independently of pandas' warning filter.

    Only the format-118 dictionary section is needed. The header map's
    twelfth offset locates it. Each label set stores parallel arrays of
    text offsets and codes, which need not be in the same order as the text.
    """
    bad = defaultdict(set)
    with lt.local_source_only(path) as source:
        f = source.stream
        header = f.read(1024)
        assert lt._stata_release(header) == 118
        order = {b"LSF": "<", b"MSF": ">"}[header.split(b"<byteorder>")[1][:3]]
        section_map = header.split(b"</header><map>", 1)[1]
        f.seek(struct.unpack_from(order + "Q", section_map, 11 * 8)[0])
        assert f.read(14) == b"<value_labels>"
        marker = f.read(5)
        while marker == b"<lbl>":
            size, name, count, length = struct.unpack(order + "I129s3xII", f.read(144))
            assert size == 8 + 8 * count + length
            offsets = struct.unpack(order + f"{count}I", f.read(4 * count))
            codes = struct.unpack(order + f"{count}i", f.read(4 * count))
            text = f.read(length)
            assert f.read(6) == b"</lbl>"
            for code, offset in zip(codes, offsets):
                try:
                    text[offset:text.index(b"\0", offset)].decode("utf-8")
                except UnicodeDecodeError:
                    bad[name.partition(b"\0")[0].decode("utf-8")].add(code)
            marker = f.read(5)
        assert marker + f.read(10) == b"</value_labels>"
    return bad


def _mali_check(path, expected_sets, rows, distinct):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        names = lt.get_dataframe(path, columns=EACI)
    assert any(issubclass(w.category, UnicodeWarning) for w in caught)
    codes = lt.get_dataframe(path, columns=EACI, convert_categoricals=False, missing_codes=False)
    assigned, labels = _dictionaries(path)
    assert [assigned[field] for field in EACI] == expected_sets
    sizes = len(codes), len(names)
    counts = codes.nunique().tolist(), names.nunique().tolist()
    assert sizes == (rows, rows)
    assert counts == (distinct, distinct)
    for field in EACI:
        expected = codes[field].map(labels[assigned[field]])
        unmapped = (codes[field].notna() & expected.isna()).sum()
        matches = expected.astype("string").equals(names[field].astype("string"))
        assert unmapped == 0 and matches, field

    bad = _non_utf8_codes(path)
    cercle = assigned["s0q02"]
    fallback_count = len(bad[cercle])
    listed = bad[cercle].issubset(labels[cercle])
    uses = codes["s0q02"].isin(bad[cercle]).sum()
    assert fallback_count == 2 and listed and uses == 0
    return set(bad)


@pytest.mark.parametrize("byteorder", ["<", ">"])
def test_unused_cercle_entries_can_warn_without_changing_answers(tmp_path, byteorder):
    path = tmp_path / "first.dta"
    frame = pd.DataFrame({field: [2, 1, 2] for field in EACI})
    labels = {"s0q01": {1: "A", 2: "B"}, "s0q04": {1: "C", 2: "D"},
              "s0q02": {1: "É", 2: "F", 3: "badX", 4: "badY"}}
    frame.to_stata(path, version=118, write_index=False, byteorder=byteorder, value_labels=labels)
    path.write_bytes(path.read_bytes().replace(b"bad", b"b\xe9d"))
    assert _mali_check(path, EACI, len(frame), [2, 2, 2]) == {"s0q02"}


@pytest.mark.requires_s3
def test_mali_first_pass_geography_and_unused_cercle_codes():
    path = countries_root() / "Mali/2017-18/Data/eaci17_s00p1.dta"
    assert _mali_check(path, ["REGION", "CERCLE", "MILIEU"], 8390, [8, 53, 3]) == {
        "CERCLE", "RESULTAT_IVIEW", "MOTIF", "MS_DDE_LDP1", "AN_DDE_LDP1",
        "AN_DFE_LDP1", "AN_DDC_LDP1", "LANGUE_IVIEW_LDP1",
    }


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,rows", [("Malawi", 4042), ("Mali", 3006)])
def test_public_cluster_geography(country, rows):
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        result = ll.Feature("cluster_features")([country])
    columns = set(result.columns)
    size, unique = len(result), result.index.is_unique
    assert size == rows and unique
    assert not set(STAFF + ["s0q02"]).intersection(columns)
    assert {"Region", "Rural"} <= columns
    if country == "Mali":
        first = result.xs("2017-18", level="t")
        first_counts = len(first), first.Region.nunique()
        assert first_counts == (953, 8)
        assert "District" not in columns
    else:
        sizes = result.groupby(level="t").size().tolist()
        assert sizes == [564, 768, 204, 881, 819, 806]
        assert "District" in columns
