"""The ordinary Burkina EHCVM roster keeps its clock on nonfinite reported age."""
from collections import Counter
from pathlib import Path
import warnings

import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library.paths import data_root


@pytest.mark.parametrize("wave_name", ["2018-19", "2021-22"])
@pytest.mark.parametrize("labelled", [False, True], ids=["finite", "labelled-inf"])
def test_burkina_age_precast(wave_name, labelled, tmp_path, monkeypatch, request):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "fixture-data-root"))
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    data_root.cache_clear()
    datetime_parse._clear_datetime_reports()
    request.addfinalizer(data_root.cache_clear)
    request.addfinalizer(datetime_parse._clear_datetime_reports)

    year = int(wave_name[:4])
    iso_by_cohort = (
        {"": "2018-07-04T10:00:00"} if year == 2018 else
        {"Panel": "2021-09-14T09:00:00", "Cross_Section": "2021-07-04T10:00:00"}
    )
    fixtures = {}
    expected = {}
    for cohort, stamp in iso_by_cohort.items():
        has_leaver = cohort == "Panel"
        n = 9 if has_leaver else 8
        fixtures_root = tmp_path / (cohort or "flat")
        fixtures_root.mkdir()
        atoms = {"grappe": [15] * n, "menage": list(range(1, n + 1))}
        s00 = pd.DataFrame({
            **atoms, "s00q23a": [stamp, f"04/07/{year}"] + [stamp] * 5 +
            ["##N/A##"] + ([stamp] if has_leaver else []),
        })
        more = [None] if has_leaver else []
        ages = ([501, 502] if labelled else [None, None]) + [-1, 47, 120.9, -0.9, 121,
                                                           503 if labelled else None] + more
        s01 = pd.DataFrame({
            **atoms, "s01q01": ["Masculin"] * 8 + ([""] if has_leaver else []),
            "s01q02": ["Chef de ménage"] * 8 + ([""] if has_leaver else []),
            "s01q04a": ages, "s01q03a": [1, 1, 9999, 1, 1, 1, 1, 1] + more,
            "s01q03b": [1] * 8 + more, "s01q03c": [2000] * 7 + [9999] + more,
            "s01q12": [1] * 8 + more,
        })
        labels = {"s01q03b": {1: "Janvier"}, "s01q12": {1: "Oui"}}
        if labelled:
            labels["s01q04a"] = {501: "Inf", 502: "-Inf", 503: "1e9999"}
        if year == 2018:
            s01["s01q00a"] = 1
        else:
            s01["pid"] = range(101, 101 + n)
            if has_leaver:
                s01["s01q00aa"] = [1] * 8 + [2]
                s01["s01q00b"] = [float("nan")] * 8 + [1]
                labels.update({"s01q00aa": {1: "OUI", 2: "NON"},
                               "s01q00b": {1: "Invented departure"}})
            else:
                s01["s01q00aa"] = float("nan")

        for index, inp in enumerate((s00, s01)):
            key = Path(cohort) / f"s0{index}_me_bfa{year}.dta"
            file = fixtures_root / key.name
            inp.to_stata(file, version=118, write_index=False,
                         value_labels=labels if index == 1 else None)
            fixtures[key] = file

        clock = pd.Timestamp(stamp)
        full_dob = round((clock - pd.Timestamp("2000-01-01")).days / 365.25, 2)
        month_dob = round((clock - pd.Timestamp("2000-01-15")).days / 365.25, 2)
        for m, value in enumerate([full_dob, year - 2000, month_dob, 47, 120, 0,
                                   full_dob, None] + more, start=1):
            alias = f"1500{m}"
            if cohort == "Cross_Section":
                alias = f"CS_{alias}"
            pid = f"1500{m}001" if year == 2018 else str(100 + m)
            expected[(wave_name, "15", alias, pid)] = (value, has_leaver and m == 9)

    reads = []
    real_reader = local_tools.get_dataframe

    def reader(path, **kwargs):
        parts = Path(path).parts
        data_pos = parts.index("Data")
        assert parts[data_pos - 1] == wave_name
        role = Path(*parts[data_pos + 1:])
        result = real_reader(fixtures[role], **kwargs)
        if role.name.startswith("s01"):
            first_ages = result["s01q04a"].iloc[:3].tolist()
            if labelled:
                assert first_ages == ["Inf", "-Inf", -1]
                assert result["s01q04a"].iloc[7] == "1e9999"
            else:
                assert all(pd.isna(a) for a in first_ages[:2])
        reads.append(role)
        return result

    def no_provider(*args, **kwargs):
        pytest.fail("invented exact roster fixtures should not call a provider")

    monkeypatch.setattr(local_tools, "get_dataframe", reader)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", no_provider)
    wave = Country("Burkina_Faso", preload_panel_ids=False)[wave_name]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", datetime_parse.DatetimeParseWarning)
        roster = wave.grab_data("household_roster")

    assert Counter(reads) == Counter(fixtures.keys())
    assert roster.index.is_unique and roster.index.names == ["t", "v", "i", "pid"]
    assert roster["Age"].dtype == "float64"
    assert set(roster.index) == set(expected)
    assert "interview_date" not in roster
    for identifier, (age, departed) in expected.items():
        row = roster.loc[identifier]
        if age is None:
            assert pd.isna(row["Age"])
        else:
            assert row["Age"] == age
        if year == 2021:
            assert bool(row.Departed) == departed
            if departed:
                assert row.DepartureReason == "Invented departure"
                assert pd.isna(row.MonthsSpent)
            else:
                assert pd.isna(row.DepartureReason)
