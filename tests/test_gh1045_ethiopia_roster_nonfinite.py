"""The live ESS1/2/3 Wave roster formatters keep their age fallbacks."""
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library.paths import data_root


INF = float("inf")
ESS2 = "2013-14"
WAVES = {
    "2011-12": ("sect1_hh_w1.dta", "household_id", "individual_id", ("hh_s1q04_a", "hh_s1q04_b")),
    "2013-14": (
        "sect1_hh_w2.dta", "household_id2", "individual_id2",
        ("hh_s1q04_a", "hh_s1q04_b", "hh_s1q04g_1", "hh_s1q04g_2",
         "hh_s1q04g_3", "hh_s1q04h"),
    ),
    "2015-16": ("sect1_hh_w3.dta", "household_id2", "individual_id2", ("hh_s1q04a", "hh_s1q04b")),
}


@pytest.fixture
def roster(monkeypatch, tmp_path, request):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})

    def build(wave_name, values, expected):
        file, household, person, fields = WAVES[wave_name]
        wave = Country("Ethiopia", preload_panel_ids=False)[wave_name]
        spec = wave.resources["household_roster"]
        assert spec["file"] == file
        assert spec["idxvars"] == {"i": household, "pid": person}
        assert list(spec["myvars"]["Age"]) == list(fields)
        # Put IEEE infinities into the already-decoded fixture. Pandas cannot
        # write infinite numbers into a Stata file; no source open is used.
        cases = [
            {household: f"fictional-{ix}", person: str(ix), "hh_s1q03": "Female",
             "hh_s1q02": "Head", "hh_s1q05": 0, **dict(zip(fields, row, strict=True))}
            for ix, row in enumerate(values, start=1)
        ]
        frame = pd.DataFrame(cases)
        reads = []

        def read(path, *args, **kwargs):
            assert Path(path).name == file
            reads.append(file)
            return frame.copy(deep=True)

        def forbid(*args, **kwargs):
            pytest.fail("unexpected acquisition in invented Ethiopia roster")

        monkeypatch.setattr(local_tools, "get_dataframe", read)
        monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", forbid)
        result = wave.grab_data("household_roster")
        assert result.index.tolist() == [
            (wave_name, f"fictional-{ix}", str(ix)) for ix in range(1, len(cases) + 1)
        ]
        assert [None if pd.isna(age) else age for age in result["Age"]] == expected
        assert datetime_parse.datetime_reports("Ethiopia", "household_roster") == []
        warm = Country("Ethiopia", preload_panel_ids=False)[wave_name].grab_data("household_roster")
        pd.testing.assert_frame_equal(result, warm, check_exact=True)
        assert reads == [file]

    return build


@pytest.mark.parametrize("wave", ["2011-12", "2015-16"])
@pytest.mark.parametrize(("values", "expected"), [
    ((INF, 24), 2),
    ((None, -INF), None),
], ids=["infinite-years", "infinite-months"])
def test_reported_age_nonfinite_uses_existing_years_or_months_path(roster, wave, values, expected):
    roster(wave, [values], [expected])


@pytest.mark.parametrize(("values", "expected"), [
    ((-INF, 24, None, None, None, None), 2),
    ((None, INF, None, None, None, None), None),
    ((21, None, None, None, None, "1e999"), 21),
    ((21, None, INF, "Yekatit", 91, 22), 22),
    ((None, 24, 1, -INF, 91, None), 2),
    ((None, 24, 1, "Yekatit", INF, None), 2),
], ids=["years", "months", "corrected", "birth-day", "birth-month", "birth-year"])
def test_ess2_nonfinite_inputs_use_live_dob_or_reported_age_fallback(roster, values, expected):
    roster(ESS2, [values], [expected])


@pytest.mark.parametrize("wave", ["2011-12", "2015-16"])
def test_reported_age_paths_keep_finite_order_and_bounds(roster, wave):
    roster(wave, [(23.9, 12), (None, 23.9), (0, 48), (999, 48), (None, None)],
           [23, 1, 0, 4, None])


def test_ess2_finite_dob_and_midyear_clock_keep_identical_result(roster):
    roster(ESS2, [
        (14, None, 1, "Yekatit", 91, None),
        (14, None, 1, 6.9, 91.9, None),
        (None, None, 1, "Meskerem", 6, None),
        (23, None, None, None, None, 24),
        (14, None, 99, "Yekatit", 91, None),
        (None, None, None, None, None, None),
    ], [14.39, 14.39, 0, 24, 14, None])
