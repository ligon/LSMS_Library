"""Malawi's two 2016 covers retain distinct internal month operands (GH #1045)."""
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import datetime_parse as dates, local_tools
from lsms_library.countries.Malawi._ import malawi


DRIVER = Path(malawi.__file__).resolve().parent.parent / "2016-17/_/crop_production.py"
OWNED = {
    "Cross_Sectional/ag_mod_g.dta::ag_g05a",
    "Cross_Sectional/ag_mod_g.dta::ag_g12b",
    "Cross_Sectional/ag_mod_p.dta::ag_p06c",
    "Panel/ag_mod_g_16.dta::ag_g05a",
    "Panel/ag_mod_g_16.dta::ag_g12b",
    "Panel/ag_mod_p_16.dta::ag_p06c",
}
XS, PN = "../Data/Cross_Sectional/", "../Data/Panel/"


def generated_covers():
    files = {}
    for side, hh, suffix, ids, months in (
        (XS, "case_id", "", ["xs"], [4, 9, 5]),
        (PN, "y3_hhid", "_16", ["pn"], [12, 1, 6]),
    ):
        keys = {hh: ids, "gardenid": ["g"], "plotid": ["plot"]}
        d = pd.DataFrame(keys)
        for name in malawi.D20_COLUMNS[2:]:
            d[name] = "" if "oth" in name else 1
        files[side + f"ag_mod_d{suffix}.dta"] = d
        files[side + f"ag_mod_g{suffix}.dta"] = pd.DataFrame(
            {**keys, "crop_code": 1, "ag_g13a": 0, "ag_g13b": 1, "ag_g13c": 2,
             "ag_g13b_oth": "", "ag_g05a": months[0], "ag_g05b": 7777,
             "ag_g12b": months[1], "ag_g01": 1})
        files[side + f"ag_mod_p{suffix}.dta"] = pd.DataFrame(
            {**keys, "ag_p0c": 1, "ag_p09a": 2, "ag_p09b": 1, "ag_p04": 7777,
             "ag_p06c": months[2], "ag_p09b_oth": ""})
        for module in ("i", "q"):
            files[side + f"ag_mod_{module}{suffix}.dta"] = pd.DataFrame(
                {hh: ids, "crop_code": 1, f"ag_{module}01": 2,
                 f"ag_{module}02a": 0, f"ag_{module}03": 0,
                 f"ag_{module}02b": 1, f"ag_{module}02c": 2,
                 f"ag_{module}02b_oth": ""})
    return files


@pytest.fixture
def leaf(tmp_path, monkeypatch):
    output = tmp_path / "crop_production.parquet"
    files = generated_covers()
    reads = []
    real_writer = local_tools.to_parquet

    def read(path, *, convert_categoricals=None, categories_only=False):
        if categories_only:      # GH #2193 label read; these P frames carry no ag_p09_1
            return {}
        assert not convert_categoricals
        reads.append(path)
        return files[path].copy()

    def read_d(path, columns):
        reads.append(path)
        return files[path][columns].copy()

    def write(frame, path, **kwargs):
        assert path == output.name
        real_writer(frame, output, absolute_path=True, **kwargs)

    monkeypatch.setitem(sys.modules, "malawi", malawi)
    monkeypatch.setattr(malawi, "read_module_d_columns", read_d)
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", write)
    monkeypatch.setattr(dates, "_DATETIME_LEDGER", {})
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    return files, reads, output


@pytest.mark.parametrize("strict", ["0", "1"])
def test_both_covers_stamp_six_exact_month_reports(leaf, monkeypatch, strict):
    files, reads, parquet = leaf
    monkeypatch.setenv("LSMS_DATE_STRICT", strict)
    namespace = runpy.run_path(str(DRIVER))
    result = namespace["df"].reset_index()
    assert set(reads) == set(files) and len(reads) == 10
    assert result.i.tolist() == ["cs-17-xs", "cs-17-xs", "pn", "pn"]
    seasonal = result.loc[~result.perennial]
    perennial = result.loc[result.perennial]
    assert seasonal.planting_month.tolist() == [4, 12]
    assert seasonal.harvest_month.tolist() == [9, 1]
    assert seasonal.Quantity.tolist() == [0.0, 0.0]
    assert perennial.planting_month.isna().all()
    assert perennial.harvest_month.tolist() == [5, 6]
    assert perennial.Quantity.tolist() == [2.0, 2.0]
    assert str(result.harvest_month.dtype) == str(result.planting_month.dtype) == "Int64"
    reports = local_tools.read_parquet_datetime_audit(parquet)
    assert {r["column"] for r in reports} == OWNED
    assert all(r["n"] == r["parsed"] == 1 for r in reports)
    dates._require_crop_month_reports(reports, {"2016-17": "2016-17"}, "Malawi")


def test_numeric_admission_and_replayed_warning_are_separate(leaf, monkeypatch):
    files, _, parquet = leaf
    files[XS + "ag_mod_g.dta"]["ag_g05a"] = "MAY"
    files[PN + "ag_mod_p_16.dta"]["ag_p06c"] = 14
    with pytest.warns(dates.DatetimeParseWarning, match="ag_p06c.*out_of_range=1"):
        runpy.run_path(str(DRIVER))
    reports = {r["column"]: r for r in local_tools.read_parquet_datetime_audit(parquet)}
    assert reports["Cross_Sectional/ag_mod_g.dta::ag_g05a"]["missing"] == 1
    assert reports["Panel/ag_mod_p_16.dta::ag_p06c"]["out_of_range"] == 1
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with pytest.raises(dates.DatetimeParseError, match="Panel/ag_mod_p_16.dta::ag_p06c"):
        dates.replay_datetime_audit(list(reports.values()), "Malawi", "crop_production",
                                    wave="2016-17", waves=["2016-17"])
    with pytest.raises(dates.DatetimeParseError, match="Panel/ag_mod_p_16.dta::ag_p06c"):
        runpy.run_path(str(DRIVER))


def test_when_the_perennial_operand_is_opened_and_empty_it_reports_zero(leaf):
    files, _, parquet = leaf
    path = PN + "ag_mod_p_16.dta"
    files[path] = files[path].iloc[:0]
    runpy.run_path(str(DRIVER))
    reports = {r["column"]: r for r in local_tools.read_parquet_datetime_audit(parquet)}
    assert set(reports) == OWNED
    assert reports["Panel/ag_mod_p_16.dta::ag_p06c"]["n"] == 0
    assert reports["Cross_Sectional/ag_mod_p.dta::ag_p06c"]["n"] == 1


def test_missing_column_does_not_claim_zero_and_strict_rejects(leaf, monkeypatch):
    files, _, parquet = leaf
    path = PN + "ag_mod_p_16.dta"
    files[path] = files[path].drop(columns="ag_p06c")
    runpy.run_path(str(DRIVER))
    reports = local_tools.read_parquet_datetime_audit(parquet)
    assert {r["column"] for r in reports} == OWNED - {"Panel/ag_mod_p_16.dta::ag_p06c"}
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with pytest.raises(dates.DatetimeParseError, match="no unique usable month-parse report"):
        runpy.run_path(str(DRIVER))


def test_fractional_legacy_cast_fails_instead_of_rounding(leaf):
    files, _, parquet = leaf
    files[XS + "ag_mod_g.dta"]["ag_g05a"] = 5.5
    with pytest.raises(TypeError):
        runpy.run_path(str(DRIVER))
    assert not parquet.exists()
