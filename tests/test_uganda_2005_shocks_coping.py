"""Uganda baseline shocks use GSEC16 alone and retain recorded coping ranks."""
from pathlib import Path
import runpy
import sys

import pandas as pd

from lsms_library import local_tools
from lsms_library.coping import MULTI_SEP, normalise_coping


def test_uganda_2005_coping_keeps_recorded_answers_in_their_ranks(monkeypatch):
    driver = (
        Path(__file__).resolve().parents[1]
        / "lsms_library/countries/Uganda/2005-06/_/shocks.py"
    )
    child_raw = "withdraw children from school and sent them for wage employment"
    work_raw = "work as self employed"
    child = "Withdrew children from school and sent them for wage employment"
    work = "Worked in self-employment"
    grid = pd.DataFrame({
        "HHID": list(range(1, 6)),
        "h16q2": ["drought"] * 5,
        # GH #1917 (THE RULE, 2026-12-10): the fifth row is answered No and
        # records no follow-up (count, year, duration, coping, expected coping
        # or difficulty), so it is not a row.
        "h16q3": ["yes"] * 4 + ["no"],
        "h16q5": [2002, 2005, 2004, 2003, None],
        "h16q6": [1] * 4 + [None],
        "h16q7a": [child_raw, work_raw, None, "formal borrowing", None],
        "h16q7b": [work_raw, child_raw, work_raw, "informal borrowing", None],
        "h16q7c": [child_raw, None, work_raw, "improve technology", None],
        # Read only as membership evidence (ruling 2026-12-11, item 4): the
        # episode count, the expected coping and the expected difficulty.
        "h16q4": [1.0] * 4 + [None],
        "h16q8a": [None] * 5,
        "h16q8b": [None] * 5,
        "h16q8c": [None] * 5,
        "h16q9": [None] * 5,
    })
    written = {}

    def read(path):
        assert path == "../Data/GSEC16.dta", "the Year-only driver must not read a cover"
        return grid.copy()

    def write(frame, path, *, datetime_audit):
        assert any(r["wave"] == "2005-06" and r["column"] == "Year"
                   and r["parsed"] == 4 for r in datetime_audit)
        written[path] = frame

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", write)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    runpy.run_path(str(driver))

    x = written["shocks.parquet"]
    assert list(x.index.names) == ["i", "t", "Shock"]
    assert list(x.index.get_level_values("i")) == [1, 2, 3, 4]
    assert x.Year.tolist() == [2002.0, 2005.0, 2004.0, 2003.0]
    assert x.Onset.isna().all() and str(x.Onset.dtype) == "float64"
    assert {path for path in local_tools.scan_script_data_refs(driver) if path.endswith(".dta")} == {"../Data/GSEC16.dta"}
    assert "HowCopedSet" not in x
    y = normalise_coping(x, "Uganda")
    credit = "Obtained credit"
    crops = "Changed cropping practices (crop choices or technology)"
    ranks = ["HowCoped0", "HowCoped1", "HowCoped2"]
    assert y[ranks].astype("string").fillna("<missing>").values.tolist() == [
        [child, work, child],
        [work, child, "<missing>"],
        ["<missing>", work, work],
        [credit, credit, crops],
    ]
    assert y["HowCopedSet"].tolist() == [
        MULTI_SEP.join([child, work]),
        MULTI_SEP.join([child, work]),
        work,
        MULTI_SEP.join([crops, credit]),
    ]
