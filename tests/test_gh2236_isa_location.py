"""The source of a cluster point can have a different date from its row."""

import json

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.derivations import derivation_records
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.sampling import SamplingRecord, sampling_records
from tests.released_data import names_no_household, same_ids, same_numbers


ISA = ("Burkina_Faso", "Ethiopia", "Malawi", "Mali", "Niger", "Nigeria",
       "Tanzania", "Uganda")
ABSENT = {
    "Burkina_Faso": {"2014"},
    "Malawi": {"2004-05", "2024-25"},
    "Niger": {"2014-15"},
    "Tanzania": {"2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"},
    "Uganda": {"2019-20"},
}
DONORS = {
    ("Burkina_Faso", "2021-22"): ("2018-19", 516),
    ("Uganda", "2005-06"): ("2009-10", 251),
}
TIMED = {
    ("Burkina_Faso", "2018-19"): "2018-09/2019-08",
    ("Burkina_Faso", "2021-22"): "2018-09/2019-08",
    ("Mali", "2018-19"): "2018-10/2019-07",
    ("Niger", "2018-19"): "2018-10/2019-07",
}


@pytest.mark.parametrize("country", ISA)
def test_file_assignment_for_each_isa_wave(country):
    survey = ll.Country(country, preload_panel_ids=False)
    assert set(survey.sampling) == set(survey.waves)
    for wave, record in survey.sampling.items():
        location = record.location
        assert location == json.loads(json.dumps(location))
        assert location["locator"] and location["confidence"] and location["source_type"]
        if wave in ABSENT.get(country, set()):
            assert location["linkage"] == "absent"
            assert "measurement_date" not in location and "source_wave" not in location
            continue
        if (country, wave) in TIMED:
            assert location["measurement_date"] == "varies"
            assert location["source_period"] == TIMED[country, wave]
        else:
            assert location["measurement_date"] == "unknown"
        assert location["source_period"] and location["concept"]
        donor = DONORS.get((country, wave))
        if donor:
            assert location["linkage"] == "borrowed"
            assert location["source_wave"] == donor[0]
            rule = derivation_records(country)[location["derivation"]]
            assert rule.table == "cluster_features" and wave in rule.waves
            assert set(rule.columns) == {"Latitude", "Longitude"}
        elif country == "Nigeria":
            assert location["linkage"] == "shared"
            other = survey.sampling[location["shared_with"]].location
            assert other["shared_with"] == wave
            for field in ("source_wave", "source_period", "locator"):
                assert other[field] == location[field]
        else:
            assert location["linkage"] == "same-wave"
            assert location["source_wave"] == wave


def test_shared_file_matches_the_round_covers():
    from lsms_library.countries.Nigeria._.nigeria import ROUND_COVERS
    records = sampling_records("Nigeria")
    for folder, spec in ROUND_COVERS.items():
        pair = {w for w, r in records.items() if r.location["source_wave"] == folder}
        assert len(pair) == 2
        for wave in pair:
            assert spec["geo"][0] in records[wave].location["locator"]
            assert records[wave].location["shared_with"] in pair - {wave}


def test_source_period_and_concept_are_distinct_from_the_survey_key():
    uganda = sampling_records("Uganda")
    donor = uganda["2005-06"].location
    assert donor["source_period"] == "2009"
    assert donor["concept"] == "enumeration-area"
    assert uganda["2010-11"].location["concept"] == "mixed"
    assert uganda["2013-14"].location["concept"] == "household-projection"
    assert sampling_records("Malawi")["2013-14"].location["concept"] == "baseline-area"
    assert sampling_records("Malawi")["2016-17"].location["concept"] == "mixed"
    assert sampling_records("Ethiopia")["2021-22"].location["concept"] == "household-projection"
    assert sampling_records("Nigeria")["2010Q3"].location["source_wave"] == "2010-11"
    with pytest.raises(TypeError, match="immutable"):
        donor["source_period"] = "2005"


def test_a_location_alone_says_nothing_about_the_sample_design():
    first = sampling_records("Malawi")["2004-05"]
    assert first.location["linkage"] == "absent"
    assert not first.documented and first.design_tag is None and first.panel is None
    assert SamplingRecord.unrecorded("Example", "2004-05").location is None


@pytest.mark.parametrize("edit", [
    {"linkage": "same-wave"}, {"linkage": "absent"}, {"linkage": "guess"},
    {"confidence": "sure"}, {"source_type": "not-found"}, {"source_wave": "2005-06"},
    {"concept": "residence"}, {"locator": ""}, {"source_period": 2009},
    {"measurement_date": "2009-10"}, {"measurement_date": "2009-02-31"},
    {"source_period": "2019-08/2018-09"}, {"source_period": "2018-00/2019-13"},
    {"derivation": "Uganda::sample::something"}, {"latitude": "extra"},
    {"shared_with": "2009-10"},
])
def test_invalid_point_claims_are_refused(edit):
    claim = dict(sampling_records("Uganda")["2005-06"].location)
    with pytest.raises(ValueError, match="location"):
        SamplingRecord.from_config("Uganda", "2005-06", {"location": {**claim, **edit}})


@pytest.mark.parametrize("field", ["locator", "source_type", "confidence", "concept",
                                  "source_wave", "source_period", "measurement_date",
                                  "derivation"])
def test_no_silent_assumptions_for_a_borrowed_point(field):
    claim = dict(sampling_records("Uganda")["2005-06"].location)
    del claim[field]
    with pytest.raises(ValueError, match=field):
        SamplingRecord.from_config("Uganda", "2005-06", {"location": claim})


@pytest.mark.requires_s3
@names_no_household
def test_country_and_feature_link_only_the_borrowed_rows():
    stack = ll.Feature("cluster_features")(["Uganda", "Burkina_Faso"])
    for (country, wave), (_, expected) in DONORS.items():
        frame = ll.Country(country).cluster_features(waves=[wave])
        assert set(frame.attrs["sampling"][country]) == {wave}
        loc = frame.attrs["sampling"][country][wave]["location"]
        assert stack.attrs["sampling"][country][wave]["location"] == loc
        view = stack.xs(country, level="country").xs(wave, level="t", drop_level=False)
        matched = same_ids(view.index, frame.index)
        assert matched
        for col in ("Latitude", "Longitude"):
            equal = same_numbers(view.loc[frame.index, col], frame[col])
            assert equal
        marked = frame["Derivation"].fillna("").str.split("+").map(
            lambda keys: loc["derivation"] in keys)
        complete = frame[["Latitude", "Longitude"]].notna().all(axis=1)
        count = int(marked.sum())
        exact = bool(marked.eq(complete).all())
        assert count == expected and exact


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,wave", list(TIMED))
@names_no_household
def test_the_timestamp_span_covers_the_points_actually_served(country, wave):
    """The survey label alone would also pass a weak check of the year."""
    table = ll.Country(country).cluster_features(waves=[wave])
    loc = table.attrs["sampling"][country][wave]["location"]
    code = {"Burkina_Faso": "bfa", "Mali": "mli", "Niger": "ner"}[country]
    member = countries_root() / country / loc["source_wave"] / "Data" / f"grappe_gps_{code}2018.dta"
    source = get_dataframe(member, convert_categoricals=False)
    source = source.set_index(source["grappe"].map(format_id))
    present = table.dropna(subset=["Latitude", "Longitude"])
    keys = present.index.get_level_values("v").astype(str)
    source = source.loc[source.index.isin(keys)]
    matched = same_ids(source.index, keys)
    assert matched
    source = source.loc[keys]
    for col in ("Latitude", "Longitude"):
        equal = same_numbers(present[col], source["coordonnes_gps__" + col])
        assert equal
    stamps = pd.to_datetime(source["coordonnes_gps__Timestamp"], errors="coerce", format="ISO8601")
    dated = bool(stamps.notna().all()) and stamps.dt.normalize().nunique() > 1
    assert dated
    months = stamps.dt.strftime("%Y-%m")
    assert loc["source_period"] == f"{months.min()}/{months.max()}"
