"""Uganda's nominal roster does not fail on a nonfinite age component."""
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import data_root


@pytest.mark.parametrize("wave_name", ["2005-06", "2018-19"])
def test_roster_build_from_invented_stata(wave_name, tmp_path, monkeypatch, request):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    dta = tmp_path / "GSEC2.dta"
    if wave_name == "2005-06":
        # This wave has direct reported age, not a four-component formatter.
        pd.DataFrame({
            "HHID": ["fake-a", "fake-b"], "PID": [1, 1], "h2q4": "Male",
            "h2q5": "Head", "h2q6": 12, "h2q9": [24, 53],
        }).to_stata(dta, write_index=False, version=118)
    else:
        pd.DataFrame({
            "hhid": ["fake-a", "fake-b", "fake-c", "fake-d", "fake-e"],
            "PID": [1, 1, 1, 1, 1], "h2q3": "Male", "h2q4": "Head",
            "h2q5": 12, "h2q8": [30.0, None, None, 120.9, -1.0],
            "h2q9a": [5, 99, 32, 10, 1], "h2q9b": [1, 2, 1, 1, 99],
            "h2q9c": [1980, 2000, 1998, 1990, 9999],
        }).to_stata(
            dta, write_index=False, version=118,
            value_labels={"h2q9b": {1: "October", 2: "Inf", 99: "DK"}},
        )

    stock_reader = local_tools.get_dataframe
    reads = []

    def fixture_reader(path, *args, **kwargs):
        assert Path(path).name == "GSEC2.dta"
        result = stock_reader(dta, *args, **kwargs)
        if wave_name == "2018-19":
            assert list(result["h2q9b"]) == ["October", "Inf", "October", "October", "DK"]
        reads.append(Path(path).name)
        return result

    def no_provider(*args, **kwargs):
        pytest.fail("invented GSEC2 should never trigger a provider read")

    monkeypatch.setattr(local_tools, "get_dataframe", fixture_reader)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", no_provider)
    wave = Country("Uganda", preload_panel_ids=False)[wave_name]
    result = wave.grab_data("household_roster")
    assert reads == ["GSEC2.dta"]
    assert result.index.is_unique
    if wave_name == "2005-06":
        assert result["Age"].tolist() == [24, 53]
        assert len(result) == 2
    else:
        assert sorted(result["Age"].dropna().tolist()) == [18, 20, 30, 120]
        assert result["Age"].isna().sum() == 1
        assert len(result) == 5


@pytest.mark.parametrize("wave_name,nominal_year", [
    ("2009-10", 2009), ("2010-11", 2010), ("2011-12", 2011),
    ("2013-14", 2013), ("2015-16", 2015), ("2018-19", 2018), ("2019-20", 2019),
])
def test_declared_four_age_components_and_nominal_reference(wave_name, nominal_year):
    wave = Country("Uganda", preload_panel_ids=False)[wave_name]
    spec = wave.resources["household_roster"]
    # 2011-12 and 2013-14 merge the visit year onto the people for babies with no age.
    people = spec.get("df_people", spec)
    plan = wave.column_mapping("df_people" if "dfs" in spec else "household_roster", people)
    fields, formatter = plan[people["file"]]["myvars"]["Age"]
    assert fields == ["h2q8", "h2q9a", "h2q9b", "h2q9c"]
    raw = [
        (120.9, 30.9, "February", 2000.9), (0, 99, "dk", 9999),
        (None, 1, "  OCT ", 2000), (None, 31, "12.9", 2000),
        (float("inf"), float("-inf"), "Inf", 2000),
        ("-Inf", "Inf", float("-inf"), "-Inf"),
        (22, 1, float("inf"), float("inf")),
    ]
    cleaned = [formatter(pd.Series(row, dtype=object)) for row in raw]
    assert cleaned == [
        [120, 30, 2, 2000], [0, None, None, None], [None, 1, 10, 2000],
        [None, 31, 12, 2000], [None, None, None, 2000],
        [None, None, None, None], [22, 1, None, None],
    ]
    # An unrelated clock column already present does not become a reference.
    clock = pd.Series([pd.Timestamp(f"{nominal_year + 1}-04-05")] * len(raw), name="Int_t")
    simple_frame = pd.DataFrame({"Age": cleaned, "Int_t": clock.copy()})
    if "dfs" in spec:
        # Nor does the visit year, for anyone but a baby born in it.
        simple_frame["VisitYear"] = nominal_year + 1
    result = wave.formatting_functions["household_roster"](simple_frame)
    ages = result["Age"].tolist()
    assert ages[:5] == [120, 0, nominal_year - 2000, nominal_year - 2000, nominal_year - 2000]
    assert pd.isna(ages[5]) and ages[6] == 22
    pd.testing.assert_series_equal(result["Int_t"], clock)
