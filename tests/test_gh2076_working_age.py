"""2014–15 age nonresponse must not erase work reports (GH #2076)."""

import importlib.util
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


@pytest.mark.parametrize("country", ["Mali", "Niger"])
def test_working_age_and_hours(monkeypatch, tmp_path, country):
    root = countries_root() / country
    name = country.lower()
    spec = importlib.util.spec_from_file_location(name, root / "_" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(sys, "path", sys.path.copy())

    ages = [0, 5, 6, 95, 98, 99, None]
    if country == "Mali":
        filename, field = "EACIIND_p1.dta", "s01q04a"
        roster = pd.DataFrame({
            "grappe": 2, "menage": 1, "s01q00": range(1, 8), field: ages,
            "s04q01": [None, None, 1, 1, 1, 1, None], "s04q02": 2, "s04q03": 2,
            "s04q21": 11, "s04q22": 11, "s04q23": 1,
            "s04q24": 1, "s04q25": 4, "s04q26": 13,
        })
        monkeypatch.setattr(local_tools, "get_categorical_mapping",
                            lambda **kwargs: {"ind_ag": "Agriculture"})
    else:
        filename, field = "ECVMA2_MS01P1.dta", "MS01Q06A"
        # Line 5 belongs to two different households (GH #679).
        key = {"GRAPPE": 2, "MENAGE": 1, "EXTENSION": [0] * 5 + [2, 2]}
        lines = [1, 2, 3, 4, 5, 5, 6]
        roster = pd.DataFrame({**key, "MS01Q00": lines, field: ages})
        labor = pd.DataFrame({
            **key, "MS04Q00": lines,
            "MS04Q01": [None, 1, 1, 1, 1, 1, None], "MS04Q02": 2, "MS04Q03": 2,
            "MS04Q05": 1, "MS04Q06": 1, "MS04Q20": 1, "MS04Q22": 1101,
            "MS04Q23": 11, "MS04Q24": 1, "MS04Q29": 1,
            "MS04Q25": 1, "MS04Q26": 4, "MS04Q27": 1, "MS04Q28": 13,
            "MS04Q48": None, "MS04Q51": None, "MS04Q51B": None,
            "MS04Q53": None, "MS04Q52": None,
        })
        monkeypatch.setattr(local_tools, "get_categorical_mapping", lambda path: {})

    labels = {95: "95 ans & plus", 98: "NSP", 99: "Manquant"}
    path = tmp_path / filename
    roster.to_stata(path, write_index=False, value_labels={field: labels})
    decoded = pd.read_stata(path)[field]
    assert decoded.iloc[3:6].tolist() == list(labels.values())

    def read(source, *, convert_categoricals):
        assert convert_categoricals is False
        if Path(source).name == filename:
            return pd.read_stata(path, convert_categoricals=False)
        assert country == "Niger" and Path(source).name == "ECVMA2_MS04P1.dta"
        return labor.copy()

    writes = []
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, path: writes.append(df))
    runpy.run_path(str(root / "2014-15" / "_" / "people_last7days.py"))
    result, = writes
    assert result.index.is_unique
    result = result.sort_index().reset_index(drop=True)
    blank = False if country == "Niger" else pd.NA
    expected = pd.Series([False, False, True, True, pd.NA, pd.NA, blank],
                         name="working_age", dtype="boolean")
    pd.testing.assert_series_equal(result["working_age"], expected)

    # Ages 98/99 here are response codes. Both workers reported activity.
    assert result.loc[4:5, "farm_work"].tolist() == [True, True]
    assert result.loc[4:5, "Industry"].tolist() == ["Agriculture", "Agriculture"]
    assert result.loc[:5, "farm_hrs"].tolist() == [0, 0, 1, 1, 1, 1]
    if country == "Niger":
        assert result.loc[1, "farm_work"]  # The age-five answer is independent.
        # Even a blank age with a reported schedule cannot prove age < 6.
        assert result.loc[6, "farm_hrs"] == 1
