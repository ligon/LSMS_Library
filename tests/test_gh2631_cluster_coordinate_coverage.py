"""Evidence for three coordinate gaps must leave other cluster checks active."""

import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.absent_columns import AbsentColumnArrivedWarning, site_b_absent_columns
from lsms_library.country import _required_scheme_columns
from lsms_library.null_read_audit import (
    NullReadError,
    NullReadWarning,
    _clear_null_read_reports,
    null_read_reports,
)


TABLE = "cluster_features"
COORDS = ("Latitude", "Longitude")
GAPS = {
    "Malawi": {
        "2004-05": (564, "not-asked", "2307", "IHS-2 HH questionnaire"),
        "2024-25": (806, "asked-not-distributed", "8507", "ihps_ihs6_household_questionnaire.pdf"),
    },
    "Uganda": {
        "2019-20": (825, "asked-not-distributed", "3902", "Uganda 2019-20 Questionnaire.pdf"),
    },
}


@pytest.fixture(autouse=True)
def clean_audit():
    _clear_null_read_reports()
    yield
    _clear_null_read_reports()


@pytest.mark.parametrize("country", GAPS)
def test_only_the_six_documented_cells_are_listed(country):
    owner = ll.Country(country, preload_panel_ids=False)
    required = _required_scheme_columns(owner.resources["Data Scheme"][TABLE])
    assert set(COORDS) <= set(required)
    registry = site_b_absent_columns(country, TABLE)
    assert registry.keys() == GAPS[country].keys()
    for wave, (_, status, catalog, form) in GAPS[country].items():
        assert owner.sampling[wave]["location"]["linkage"] == "absent"
        assert set(registry[wave]) == set(COORDS)
        for column in COORDS:
            entry = registry[wave][column]
            assert entry["status"] == status
            assert catalog in entry["evidence"] and form in entry["evidence"]


@pytest.mark.parametrize("country,gap,other", [
    ("Malawi", "2004-05", "2010-11"),
    ("Malawi", "2024-25", "2019-20"),
    ("Uganda", "2019-20", "2018-19"),
])
def test_arrivals_and_unexplained_losses_still_reach_the_reader(monkeypatch, country, gap, other):
    # Invented rows, finalized through the real country scheme and registry.
    owner = ll.Country(country, preload_panel_ids=False)
    scheme = owner.resources["Data Scheme"][TABLE]
    frame = pd.DataFrame({
        "t": [gap, other, other], "v": ["a", "b", "c"],
        "Region": "Example", "District": "Example", "Rural": "Urban",
    }).set_index(["t", "v"])
    for column in COORDS:
        frame[column] = pd.array([None, 1, None], dtype="Float64")

    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    # The comparison wave contains one point and one blank. Neither an
    # arrival in the listed wave nor an entirely empty field has occurred.
    with warnings.catch_warnings():
        warnings.simplefilter("error", AbsentColumnArrivedWarning)
        served = owner._finalize_result(frame.copy(), scheme, TABLE)
    assert len(served) == 3 and served.Latitude.count() == served.Longitude.count() == 1
    assert not null_read_reports(country, TABLE)

    arrived = frame.copy()
    arrived.loc[(gap, "a"), "Longitude"] = 1
    with pytest.warns(AbsentColumnArrivedWarning, match=rf"{gap}.*\['Longitude'\]"):
        result = owner._finalize_result(arrived, scheme, TABLE)
    assert result.Longitude.count() == 2 and result.Latitude.count() == 1

    for column in COORDS:
        broken = frame.copy()
        broken[column] = pd.NA
        with pytest.raises(NullReadError, match=rf"{column}.*{other}") as exc:
            owner._finalize_result(broken, scheme, TABLE)
        assert gap not in str(exc.value)

    # An unrelated missing field in the very same wave is still an error.
    lost = frame.copy()
    lost.loc[(gap, "a"), "Rural"] = pd.NA
    with pytest.raises(NullReadError, match=rf"Rural.*{gap}"):
        owner._finalize_result(lost, scheme, TABLE)


@pytest.mark.requires_s3
def test_pooled_and_single_wave_cluster_coverage(monkeypatch):
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    countries = ["Albania", "CotedIvoire", "Malawi", "Uganda"]
    early = ("1985-86", "1986-87", "1987-88", "1988-89")
    expected = {("Albania", "Rural"): ("2003", "2004"),
                **{("CotedIvoire", column): early for column in COORDS}}
    for country in ("Albania", "CotedIvoire"):
        assert not site_b_absent_columns(country, TABLE)
    with warnings.catch_warnings(record=True) as events:
        warnings.simplefilter("always", NullReadWarning)
        pooled = ll.Feature(TABLE)(countries)
    reports = null_read_reports(table=TABLE)
    assert len(reports) == sum(issubclass(w.category, NullReadWarning) for w in events) == 3
    assert all(r["scope"] == "waves" for r in reports)
    assert {(r["country"], r["column"]): tuple(r["waves"]) for r in reports} == expected
    for (country, column), waves in expected.items():
        counts = []
        for wave in waves:
            values = pooled.xs((country, wave), level=("country", "t"))[column]
            assert values.count() == 0
            counts.append(len(values))
        assert counts == ([449, 448] if country == "Albania" else [100] * 4)

    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    for country, waves in GAPS.items():
        owner = ll.Country(country)
        for wave, (rows, *_) in waves.items():
            single = owner.cluster_features(waves=[wave])
            selected = pooled.xs((country, wave), level=("country", "t"))
            assert len(single) == len(selected) == rows
            for column in COORDS:
                assert single[column].count() == selected[column].count() == 0
                assert pd.api.types.is_float_dtype(single[column])
    # Both empty coordinate fields raise on a lone CILSS read. Strict
    # mode stops at the first, so check the country and table here.
    for country, wave in (("Albania", "2003"), ("CotedIvoire", early[0])):
        with pytest.raises(NullReadError, match=f"{country}/{TABLE}"):
            ll.Country(country).cluster_features(waves=[wave])
