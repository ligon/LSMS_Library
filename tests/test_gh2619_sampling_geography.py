"""Area labels belong to a table, field and survey wave (GH #2619)."""

import pickle

import pandas as pd
import pytest

from lsms_library import Country, Feature, sampling
from lsms_library.sampling import SamplingRecord


def _evidence(coverage):
    return dict(coverage=coverage, source_type="derived-from-data",
                confidence="high", locator="Cover fields by sampling unit.")


def _area(**changes):
    field = dict(_evidence("complete"), level="province", source="cover.dta, province",
                 meaning="Province code on the survey cover.", parents=[],
                 comparability="first")
    return {**field, **changes}


def _record(**tables):
    return SamplingRecord.from_config("Example", "1", {"geography": tables})


def test_geography_has_its_own_provenance_and_separate_table_definitions():
    cluster = {"Region": _area(level="unknown", parents="unknown",
                               meaning="Codes without a key."),
               "District": _evidence("absent")}
    sample = {"Region": _area(coverage="partial"),
              "District": _area(coverage="blank", level="district", parents=["Region"],
                                source="cover.dta, district", meaning="District code.")}
    record = _record(cluster_features=cluster, sample=sample)
    assert record.geography == {"cluster_features": cluster, "sample": sample}
    assert record.design_tag is record.location is record.strata_holds is None
    assert record.source_type is None and not record.documented
    assert _record(sample={"Region": _evidence("blank")}).geography
    assert SamplingRecord.unrecorded("Example", "2").geography is None
    with pytest.raises(ValueError, match="design_tag"):
        SamplingRecord.from_config("Example", "1", {"geography": record.geography,
                                                    "confidence": "high"})


@pytest.mark.parametrize("key", [
    "coverage", "source_type", "confidence", "locator",
    "level", "source", "meaning", "parents", "comparability",
])
def test_every_populated_field_needs_its_own_definition_and_evidence(key):
    field = _area(coverage="partial")
    del field[key]
    with pytest.raises(ValueError, match=rf"Example/1: geography.sample.Region.*{key}"):
        _record(sample={"Region": field})


@pytest.mark.parametrize("changes", [
    {"coverage": "all"}, {"coverage": "absent"}, {"confidence": "maybe"},
    {"source_type": "inferred"}, {"locator": " "}, {"level": " padded"},
    {"source": None}, {"meaning": 5}, {"note": ""}, {"boundary": "unknown"},
    {"comparability": "stable"}, {"comparability": "changed"},
    {"parents": None}, {"parents": "District"}, {"parents": ["Region"]},
    {"parents": ["District", "District"]}, {"parents": [["District"]]},
])
def test_invalid_geographic_field_is_rejected(changes):
    with pytest.raises(ValueError, match=r"Example/1: .*geography.sample.Region"):
        _record(sample={"Region": _area(**changes), "District": _area()})


@pytest.mark.parametrize("tables", [
    {}, {"samples": {}}, {"sample": []}, {"sample": {"Rayon": _area()}},
    {"cluster_features": {"Region": _area()}},
    {"cluster_features": {"Region": _area(), "District": None}},
    {"sample": {"Region": {1: "value"}}},
    {"sample": {"District": {**_evidence("blank"), "level": "district"}}},
    {"sample": {"Region": {**_evidence("absent"), "source": "cover.dta"}}},
])
def test_unrecognized_or_incomplete_blocks_are_rejected(tables):
    with pytest.raises(ValueError, match="Example/1: .*geography"):
        _record(**tables)


def test_parents_are_observable_on_this_table_and_form_no_cycles():
    district = _area(parents=["Region"])
    for region in ("absent", "blank"):
        with pytest.raises(ValueError, match="without observed values"):
            _record(sample={"District": district, "Region": _evidence(region)})
    with pytest.raises(ValueError, match="same table"):
        _record(sample={"District": district},
                cluster_features={"Region": _area(), "District": _area()})
    with pytest.raises(ValueError, match="cycle"):
        _record(sample={"Region": _area(parents=["District"]), "District": district})
    with pytest.raises(ValueError, match="coverage"):
        _record(sample={"District": district, "Region": {"level": "province"}})


def test_a_zone_keeps_its_own_field():
    fields = {"Region": _area(), "District": _evidence("absent"),
              "Ecological_zone": _area(level="ecological zone")}
    assert _record(cluster_features=fields).geography["cluster_features"] == fields


@pytest.mark.parametrize("name", ["County", "Rayon", "Woreda"])
def test_a_local_name_for_the_district_is_a_level_not_a_field(name):
    """GH #2842: the column is District, and the record's level names it."""
    fields = {"Region": _area(), "District": _area(level=name.lower(), parents=["Region"])}
    record = _record(cluster_features=fields).geography["cluster_features"]
    assert record["District"]["level"] == name.lower()
    with pytest.raises(ValueError, match=name):
        _record(cluster_features={**fields, name: fields["District"]})


def test_selection_and_attributes_preserve_the_record_and_missing_review(
        monkeypatch, tmp_path):
    record = _record(sample={"Region": _area(), "District": _area(parents=["Region"])})
    monkeypatch.setattr(sampling, "sampling_records", lambda country: {"1": record})
    frame = pd.DataFrame({"t": ["1", "2"], "Region": ["A", None]}).set_index("t")
    expected = frame.copy()
    sampling.attach(frame, "Example", known_waves=["1", "2"])
    pd.testing.assert_frame_equal(frame, expected)
    assert frame.attrs["sampling_resolution"] == {"Example": "exact"}
    path = tmp_path / "frame.parquet"
    frame.to_parquet(path)
    first, second = sampling.records_from_attrs(pd.read_parquet(path))
    assert first == record == pickle.loads(pickle.dumps(record))
    assert second.geography is None and second.wave == "2"
    with pytest.raises(TypeError, match="immutable"):
        first.geography["sample"]["Region"]["level"] = "district"
    with pytest.raises(TypeError, match="immutable"):
        first.geography["sample"]["District"]["parents"].clear()
    unknown = frame.loc[["2"]]
    sampling.attach(unknown, "Example", known_waves=["1", "2"])
    assert list(unknown.attrs["sampling"]["Example"]) == ["2"]
    assert sampling.records_for_frame(pd.DataFrame(), "Example") == (
        {"1": record}, "all-waves (no t axis)")


def test_country_exposes_the_survey_evidence_without_reading_the_data():
    albania = Country("Albania", preload_panel_ids=False).sampling
    for wave, level, variable in [
        ("2002", "district", "m0_q1a"), ("2003", "stratum", "STRATUM"),
        ("2004", "district", "m0_distr"), ("2005", "stratum", "m0_stratum"),
    ]:
        field = albania[wave].geography["cluster_features"]["Region"]
        assert field["level"] == level and variable in field["source"]
        assert field["comparability"] == ("first" if wave == "2002" else "changed")
    district = albania["2004"].geography["cluster_features"]["Region"]
    assert "2002/Data/metadata_cl.dta" in district["source"]
    assert albania["2008"].geography is None
    assert albania["2012"].geography is None
    timor = Country("Timor-Leste", preload_panel_ids=False).sampling
    first = timor["2001"].geography["cluster_features"]["Region"]
    assert first["coverage"] == "complete" and first["level"] == "unknown"
    assert timor["2007-08"].geography["cluster_features"]["Region"]["comparability"] == "unknown"


@pytest.mark.requires_s3
def test_feature_preserves_the_country_wave_readings_across_code_collisions():
    names = ["Albania", "CotedIvoire", "Azerbaijan", "Timor-Leste"]
    rows = Feature("cluster_features")(names)
    records = rows.attrs["sampling"]
    assert rows.attrs["sampling_resolution"] == {name: "exact" for name in names}
    assert sum(map(len, records.values())) == 13
    for name in names:
        country = Country(name, preload_panel_ids=False)
        selected = rows.xs(name, level="country")
        assert set(records[name]) == set(selected.index.get_level_values("t"))
        for wave, record in records[name].items():
            assert record == country.sampling[wave]
            fields = record.geography["cluster_features"]
            assert fields["Region"]["coverage"] == "complete"
            assert selected.xs(wave, level="t").Region.notna().all()
            served = name == "Azerbaijan"  # its rayon codes, GH #2842
            assert fields["District"]["coverage"] == ("complete" if served else "absent")
        assert ("District" in country.cluster_features()) == served
    early = rows.xs("Albania", level="country")
    districts = early.xs("2002", level="t").Region
    strata = early.xs("2003", level="t").Region
    assert strata.nunique() == 16 and strata.isin(districts).all()
    one = Country("Albania", preload_panel_ids=False).cluster_features(waves=["2003"])
    assert one.attrs["sampling"]["Albania"] == {"2003": records["Albania"]["2003"]}


@pytest.mark.requires_s3
def test_rayon_codes_need_the_zone_and_equal_the_source_as_text():
    from lsms_library.local_tools import format_id, get_dataframe

    country = Country("Azerbaijan", preload_panel_ids=False)
    points = get_dataframe(country["1995"].file_path / "Data" / "PP.dta")
    frame = country.cluster_features().xs("1995", level="t")
    field = country.sampling["1995"].geography["cluster_features"]["District"]
    assert field["parents"] == ["Region"] and field["level"] == "rayon"
    assert frame.groupby("District", observed=True).Region.nunique().gt(1).sum() == 2
    codes = points.raion.astype(str).set_axis(points.ppid.map(format_id))
    matched = codes.reindex(frame.index).eq(frame.District).sum()
    assert matched == len(frame) == 168


@pytest.mark.requires_s3
def test_cotedivoire_classification_break_and_spelling_change_are_separate():
    from lsms_library.local_tools import get_dataframe

    country = Country("CotedIvoire", preload_panel_ids=False)
    rows = country.cluster_features()
    areas = {t: r.geography["cluster_features"]["Region"]
             for t, r in rows.attrs["sampling"]["CotedIvoire"].items()}
    assert areas["1988-89"]["level"] == "survey region"
    assert areas["2018-19"]["comparability"] == "changed"
    assert "Abidjan" in areas["2018-19"]["note"]
    assert areas["2021-22"]["comparability"] == "same-definition"
    assert "case" in areas["2021-22"]["note"]
    assert country.sampling["2021-22"].cluster_id_continuity == "stable"
    # Compare the label for each underlying code before the display mapping.
    bindings = []
    for wave, file in [("2018-19", "Menage/s00_me_CIV2018.dta"),
                       ("2021-22", "s00_me_civ2021.dta")]:
        path = country[wave].file_path / "Data" / file
        names = get_dataframe(path, columns=["s00q01"]).s00q01.astype("string")
        codes = get_dataframe(path, columns=["s00q01"], convert_categoricals=False).s00q01
        assert names.groupby(codes).nunique().eq(1).sum() == 33
        bindings.append(names.groupby(codes).first())
        assert set(names.str.upper()) == set(rows.xs(wave, level="t").Region)
    first, second = bindings
    assert first.ne(second).sum() == 23 and first.equals(second.str.upper())
