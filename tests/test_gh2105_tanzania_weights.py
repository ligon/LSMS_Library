"""Tanzania round 4 weights on invented UPD tracking lines (GH #2105)."""

import runpy

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools


@pytest.fixture
def cover():
    # A number reused across rounds, two origins for one interview,
    # a split-off, a repeated missing weight and a Refresh interview.
    return pd.DataFrame({
        "r_hhid": ["same", "same", "same", "split", "gap", "gap", "fresh"],
        "round": [3, 4, 4, 4, 4, 4, 4],
        "ha_07_1": ["NO", "YES", "YES", "YES", "YES", "YES", "NO"],
        "ha_10": [1, 1, 1, 2, 1, 1, None],
        "weight": [13, 2, 2, 6, None, None, 10],
        "clusterid": [1, 2, 3, 4, 5, 5, 6],
        "strataid": [1, 2, 2, 2, 2, 2, None],
        "urb_rur": ["RURAL"] * 7,
    })


def _produce(country, cover, monkeypatch):
    writes = []

    def read(path):
        assert path == "../Data/upd4_hh_a.dta"
        return cover.copy()

    def write(frame, path):
        assert path == "sample.parquet"
        writes.append(frame)

    with monkeypatch.context() as patch:
        patch.setattr(local_tools, "get_dataframe", read)
        patch.setattr(local_tools, "to_parquet", write)
        runpy.run_path(str(country["2014-15"].file_path / "_" / "sample.py"))
    [sample] = writes
    return sample


def test_extended_and_refresh_weight_denominators(cover, monkeypatch):
    country = ll.Country("Tanzania", preload_panel_ids=False)
    with pytest.warns(RuntimeWarning, match=r"1 \(i, t\) pair.*GH #323"):
        raw = _produce(country, cover, monkeypatch)
    assert raw.index.is_unique and len(raw) == 5
    columns = ["weight", "panel_weight"]
    assert raw.loc[("same", "2012-13"), columns].tolist() == [13, 13]
    wave = raw.xs("2014-15", level="t", drop_level=False)
    rows = wave.droplevel("t")
    assert pd.isna(rows.loc["same", "v"])
    assert rows.loc["same", columns].tolist() == [2, 2]
    assert rows.loc["split", columns].tolist() == [6, 6]
    assert rows.loc["gap", columns].isna().all()
    assert rows.loc["fresh", "weight"] == 10
    assert pd.isna(rows.loc["fresh", "panel_weight"])

    # Count each interview once. The pooled mean is 6 and the mean of
    # the nonmissing Extended weights is 4. Neither includes the gap.
    result = country._finalize_result(
        wave.copy(), country.resources["Data Scheme"]["sample"], "sample"
    ).droplevel("t")
    assert result.index.is_unique and set(result.index) == set(rows.index)
    assert result.loc["same", columns].tolist() == pytest.approx([2 / 6, 2 / 4])
    assert result.loc["split", columns].tolist() == pytest.approx([6 / 6, 6 / 4])
    assert result.loc["gap", columns].isna().all()
    assert result.loc["fresh", "weight"] == pytest.approx(10 / 6)
    assert pd.isna(result.loc["fresh", "panel_weight"])


@pytest.mark.parametrize("column, value", [("weight", 3), ("weight", None), ("ha_07_1", "NO")])
def test_conflicting_tracking_lines_are_refused(cover, monkeypatch, column, value):
    country = ll.Country("Tanzania", preload_panel_ids=False)
    cover.loc[2, column] = value
    with pytest.raises(AssertionError, match="vary within"):
        _produce(country, cover, monkeypatch)
