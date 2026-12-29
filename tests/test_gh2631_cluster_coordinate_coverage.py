"""Recorded coordinate gaps must leave other cluster checks active."""

import os
from pathlib import Path
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.absent_columns import (
    AbsentColumnArrivedWarning,
    absent_columns,
    site_b_absent_columns,
)
from lsms_library.country import _required_scheme_columns
from lsms_library.null_read_audit import (
    NullReadError,
    NullReadWarning,
    _clear_null_read_reports,
    null_read_reports,
)
from lsms_library.paths import countries_root, data_root


TABLE = "cluster_features"
COORDS = ("Latitude", "Longitude")
GAPS = {
    "CotedIvoire": {
        "1985-86": (100, "not-asked", "83", "cot24A_V2.pdf"),
        "1986-87": (100, "not-asked", "84", "cot23_V2.pdf"),
        "1987-88": (100, "not-asked", "85", "cot25A_V2.pdf"),
        "1988-89": (100, "not-asked", "82", "cot30A_V2.pdf"),
    },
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
def test_only_the_documented_cells_are_listed(country):
    owner = ll.Country(country, preload_panel_ids=False)
    required = _required_scheme_columns(owner.resources["Data Scheme"][TABLE])
    assert set(COORDS) <= set(required)
    registry = site_b_absent_columns(country, TABLE)
    assert registry.keys() == GAPS[country].keys()
    for wave, (_, status, catalog, form) in GAPS[country].items():
        if country == "CotedIvoire":
            assert owner.sampling[wave].location is None
        else:
            assert owner.sampling[wave]["location"]["linkage"] == "absent"
        assert set(registry[wave]) == set(COORDS)
        for column in COORDS:
            entry = registry[wave][column]
            assert entry["status"] == status
            assert catalog in entry["evidence"] and form in entry["evidence"]


@pytest.mark.parametrize("country,gap,other", [
    ("CotedIvoire", "1985-86", "2018-19"),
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
    expected = {("Albania", "Rural"): ("2003", "2004")}
    assert not site_b_absent_columns("Albania", TABLE)
    with warnings.catch_warnings(record=True) as events:
        warnings.simplefilter("always", NullReadWarning)
        pooled = ll.Feature(TABLE)(countries)
    reports = null_read_reports(table=TABLE)
    assert len(reports) == sum(issubclass(w.category, NullReadWarning) for w in events) == 1
    assert all(r["scope"] == "waves" for r in reports)
    assert {(r["country"], r["column"]): tuple(r["waves"]) for r in reports} == expected
    for (country, column), waves in expected.items():
        counts = []
        for wave in waves:
            values = pooled.xs((country, wave), level=("country", "t"))[column]
            assert values.count() == 0
            counts.append(len(values))
        assert counts == [449, 448]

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
    for wave in ("2003", "2004"):
        with pytest.raises(NullReadError, match=f"Albania/{TABLE}"):
            ll.Country("Albania").cluster_features(waves=[wave])


def _albania_cluster_blobs_available() -> bool:
    """True when Albania's L1 blobs for cluster_features (2002-05) are cached locally."""
    alb = Path(countries_root()) / "Albania"
    cache = Path(data_root()) / "dvc-cache"
    dvc_files = [
        alb / "2002/Data/metadata_cl.dta.dvc",
        alb / "2003/Data/w2_roster_all.dta.dvc",
        alb / "2004/Data/w3_hh_basic.dta.dvc",
        alb / "2005/Data/identification_cl.dta.dvc",
    ]
    for dvc in dvc_files:
        if not dvc.is_file():
            return False
        md5 = yaml.safe_load(dvc.read_text(encoding="utf-8"))["outs"][0]["md5"]
        if not (cache / md5[:2] / md5[2:]).is_file():
            return False
    return True


def test_albania_rural_omission_remains_unconfirmed_and_guarded(monkeypatch):
    """Albania 2003/2004 Rural remains unconfirmed (Part 1 forms absent) and keeps Site B active."""
    owner = ll.Country("Albania", preload_panel_ids=False)
    scheme = owner.resources["Data Scheme"][TABLE]
    required = _required_scheme_columns(scheme)
    assert {"Region", "Rural"} <= set(required)

    listed = absent_columns("Albania", TABLE)
    assert set(listed) == {"2003", "2004"}
    for wave in ("2003", "2004"):
        assert set(listed[wave]) == {"Rural"}
        reason = listed[wave]["Rural"]
        assert "alb03q1.pdf" in reason and "alb04hhq1.pdf" in reason
        assert "alb04hhq2.pdf" in reason
    assert site_b_absent_columns("Albania", TABLE) == {}

    # Synthetic pooled frame: comparison wave 2002 has partial missingness (1 populated, 1 NA);
    # 2003 and 2004 are entirely absent on Rural.
    frame = pd.DataFrame({
        "t": ["2002", "2002", "2003", "2004"],
        "v": ["1", "2", "1", "1"],
        "Region": ["1", "2", "3", "BERAT"],
        "Rural": pd.array(["Urban", pd.NA, pd.NA, pd.NA], dtype="string"),
    }).set_index(["t", "v"])

    # Default mode: emits wave-scoped NullReadWarning naming 2003 and 2004 only (not 2002).
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        served = owner._finalize_result(frame.copy(), scheme, TABLE)
    assert len(served) == 4
    assert served.loc["2002", "Rural"].count() == 1
    assert served.loc["2003", "Rural"].count() == 0
    assert served.loc["2004", "Rural"].count() == 0
    assert not [w for w in caught if issubclass(w.category, AbsentColumnArrivedWarning)]
    reports = null_read_reports("Albania", TABLE)
    assert len(reports) == 1
    assert reports[0]["column"] == "Rural"
    assert reports[0]["scope"] == "waves"
    assert tuple(reports[0]["waves"]) == ("2003", "2004")

    # Strict mode: unconfirmed 2003/2004 omission raises NullReadError (does not blame 2002).
    _clear_null_read_reports()
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    with pytest.raises(NullReadError, match=r"Rural.*2003.*2004") as exc:
        owner._finalize_result(frame.copy(), scheme, TABLE)
    assert "2002" not in str(exc.value)

    # Genuinely broken comparison wave (2002 loses all Rural or Region values): raises on 2002.
    _clear_null_read_reports()
    broken_region = frame.copy()
    broken_region.loc["2002", "Region"] = pd.NA
    with pytest.raises(NullReadError, match=r"Region.*2002"):
        owner._finalize_result(broken_region, scheme, TABLE)

    # Arrival guard: if 2003 or 2004 gains Rural values, AbsentColumnArrivedWarning fires.
    for wave in ("2003", "2004"):
        _clear_null_read_reports()
        monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
        arrived = frame.copy()
        arrived.loc[(wave, "1"), "Rural"] = "Rural"
        with pytest.warns(AbsentColumnArrivedWarning, match=rf"{wave}.*\['Rural'\]"):
            res = owner._finalize_result(arrived, scheme, TABLE)
        assert res.loc[wave, "Rural"].count() == 1


def test_albania_cluster_features_single_wave_and_pooled_offline(monkeypatch):
    """Real Albania cluster_features coverage (2002-05) when L1 blobs are cached locally."""
    if not _albania_cluster_blobs_available():
        pytest.skip("Albania L1 cluster_features blobs not present in local cache")

    owner = ll.Country("Albania", preload_panel_ids=False)

    # Pooled read across all four cluster waves: 450 + 449 + 448 + 480 = 1,827 rows.
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", NullReadWarning)
        pooled = owner.cluster_features()
    assert len(pooled) == 1827
    assert {"Region", "Rural"} <= set(pooled.columns)
    for wave, expected_rows, expected_rural in (
        ("2002", 450, 450),
        ("2003", 449, 0),
        ("2004", 448, 0),
        ("2005", 480, 480),
    ):
        sub = pooled.xs(wave, level="t")
        assert len(sub) == expected_rows
        assert sub["Region"].count() == expected_rows
        assert sub["Rural"].count() == expected_rural
    reports = null_read_reports("Albania", TABLE)
    assert len(reports) == sum(issubclass(w.category, NullReadWarning) for w in caught) == 1
    assert reports[0]["column"] == "Rural"
    assert tuple(reports[0]["waves"]) == ("2003", "2004")

    # Single-wave reads for 2003 and 2004 keep all rows and required Rural column,
    # warn in default mode, and fail in strict mode.
    for wave, expected_rows in (("2003", 449), ("2004", 448)):
        _clear_null_read_reports()
        monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
        with pytest.warns(NullReadWarning, match=r"Albania/cluster_features.*Rural"):
            single = owner.cluster_features(waves=[wave])
        assert len(single) == expected_rows
        assert "Rural" in single.columns and single["Rural"].count() == 0

        _clear_null_read_reports()
        monkeypatch.setenv("LSMS_READ_STRICT", "1")
        with pytest.raises(NullReadError, match=r"Albania/cluster_features.*Rural"):
            owner.cluster_features(waves=[wave])

    # Comparison waves 2002 and 2005 pass cleanly under strict mode.
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    for wave, expected_rows in (("2002", 450), ("2005", 480)):
        _clear_null_read_reports()
        single = owner.cluster_features(waves=[wave])
        assert len(single) == expected_rows
        assert single["Rural"].count() == expected_rows
        assert not null_read_reports("Albania", TABLE)
