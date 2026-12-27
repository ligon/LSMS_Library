"""Mali EAC-I 2014–15 records Manquant separately from Non and age skips."""

import importlib.util
from pathlib import Path
import runpy
import sys

import pandas as pd

from lsms_library import local_tools
from lsms_library.paths import countries_root


def test_activity_nonresponse_and_job_schedules(monkeypatch):
    root = countries_root() / "Mali"
    spec = importlib.util.spec_from_file_location("mali", root / "_" / "mali.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, "mali", module)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(local_tools, "get_categorical_mapping", lambda **kwargs: {})

    # Three activity questions, then each job's occupation, months, hours,
    # days. Keep the seven-day answers independent of annual job schedules.
    roster = pd.DataFrame([
        (21, 9, 9, 9, 99, 99, 99, 99, None, None, None, None),  # Manquant
        (22, 2, 2, 2, 11, 1, 4, 13, None, None, None, None),  # Non
        (5, None, None, None, None, None, None, None, None, None, None, None),
        (6, 9, 2, 1, 21, 2, 4, 13, None, None, None, None),
        (98, 1, 9, 2, 11, 1, 4, 13, 12, 1, 8, 13),
        (32, 2, 1, 9, 62, 3, 4, 13, 21, 4, 4, 13),
        (33, 1, 1, 1, 11, 99, 4, 13, 62, 1, 4, 99),
    ], columns=[
        "s01q04a", "s04q01", "s04q02", "s04q03",
        "s04q21", "s04q24", "s04q25", "s04q26",
        "s04q44", "s04q47", "s04q48", "s04q49",
    ]).assign(grappe=98001, menage=1, s01q00=range(1, 8))

    def read(source, *, convert_categoricals):
        assert Path(source).name == "EACIIND_p1.dta"
        assert convert_categoricals is False
        return roster.copy()

    writes = []
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, path: writes.append(df))
    runpy.run_path(str(root / "2014-15" / "_" / "people_last7days.py"))
    result, = writes
    assert result.index.is_unique
    result = result.sort_index().reset_index(drop=True)
    flags = pd.DataFrame({
        "farm_work": [None, False, None, None, True, False, True],
        "SOB_work": [None, False, None, False, None, True, True],
        "wage_work": [None, False, None, True, False, None, True],
        "working_age": [True, True, False, True, None, True, True],
    }, dtype="boolean")
    hours = pd.DataFrame({
        "farm_hrs": [None, 0, 0, None, 3, 0, None],
        "SB_hrs": [None, 0, 0, 0, None, 3, None],
        "wage_hrs": [None, 0, 0, 2, 0, 4, None],
    }, dtype=float)
    pd.testing.assert_frame_equal(result[flags.columns], flags)
    pd.testing.assert_frame_equal(result[hours.columns], hours)
