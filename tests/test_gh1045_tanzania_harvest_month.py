"""Tanzania's crop end month is a code, not a derived date (GH #1045)."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import _build_registry as registry
from lsms_library import datetime_parse as dates
from lsms_library.country import Country


@pytest.fixture
def tz():
    root = Path(__file__).resolve().parents[1]
    spec = spec_from_file_location("tanzania_month_test",
        root / "lsms_library/countries/Tanzania/_/tanzania.py")
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    dates._clear_datetime_reports()
    yield mod
    dates._clear_datetime_reports()


@pytest.mark.parametrize("wave", ["2019-20", "2020-21"])
def test_seasonal_unfinished_is_a_missing_month_not_an_error(tz, monkeypatch, wave):
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    # Legacy numeric admission rejects names but accepts numeric text.
    raw = pd.Series(["1", 0, "12", None, "JUNE"], index=[4, 3, 2, 1, 0])
    result = tz._months_to_int(raw, wave=wave, module="4A", column="ag4a_24_2")
    pd.testing.assert_series_equal(result, pd.Series(
        pd.array([1, pd.NA, 12, pd.NA, pd.NA], dtype="Int64"), index=raw.index))
    report, = dates.datetime_reports("Tanzania", "crop_production")
    assert (report["kind"], report["column"], report["wave"]) == ("month", "ag4a_24_2", wave)
    assert (report["parsed"], report["missing"], report["sentinel"],
            report["imputed_day"], report["imputed_month"]) == (2, 3, 0, 0, 0)


@pytest.mark.parametrize("module,column,value", [
    ("4A", "ag4a_24_2", 13),
    ("6A", "ag6a_07_4", 0),
    ("6B", "ag6b_07_4", 0),
])
def test_other_non_month_codes_report_out_of_range(tz, monkeypatch, module, column, value):
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    kwargs = dict(wave="2020-21", module=module, column=column)
    with pytest.warns(dates.DatetimeParseWarning, match="out_of_range=1"):
        assert tz._months_to_int(pd.Series([value]), **kwargs).isna().all()
    assert dates.datetime_reports("Tanzania", "crop_production")[0]["sentinel"] == 0
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with pytest.raises(dates.DatetimeParseError, match="out_of_range=1"):
        tz._months_to_int(pd.Series([value]), **kwargs)


def test_fractional_code_remains_a_failed_numeric_cast(tz):
    with pytest.raises(TypeError):
        tz._months_to_int(pd.Series([6.5]), wave="2020-21", module="4A",
                          column="ag4a_24_2")


def _crop_month_readers():
    t = Country("Tanzania", preload_panel_ids=False)
    m = Country("Malawi", preload_panel_ids=False)
    return {
        # GH #2097 (ruling 2026-12-22): the four NPS rounds, logical waves of
        # the folder 2008-15, carry the parser token like the modern waves.
        "R1": lambda: t["2008-09"]._input_hash("crop_production"),
        "R2": lambda: t["2010-11"]._input_hash("crop_production"),
        "R3": lambda: t["2012-13"]._input_hash("crop_production"),
        "UPD": lambda: t["2014-15"]._input_hash("crop_production"),
        "SDD": lambda: t["2019-20"]._input_hash("crop_production"),
        "W5": lambda: t["2020-21"]._input_hash("crop_production"),
        "TZA": lambda: t._table_cache_hash("crop_production", t.waves),
        "other table": lambda: t["2019-20"]._input_hash("plot_features"),
        "round other table": lambda: t["2014-15"]._input_hash("plot_features"),
        "round sample": lambda: t["2008-09"]._input_hash("sample"),
        "other country": lambda: m["2019-20"]._input_hash("crop_production"),
        "Malawi 2016 owner": lambda: m["2016-17"]._input_hash("crop_production"),
        "Malawi 2016 Other": lambda: m["2016-17"]._input_hash("plot_features"),
        "other country aggregate": lambda: m._table_cache_hash("crop_production", m.waves),
        "global crop": lambda: registry.build_transforms_fingerprint("crop_production"),
        "global dates": lambda: registry.build_transforms_fingerprint("interview_date"),
    }


def _moved_by_noop_edit(monkeypatch, edited):
    readers = _crop_month_readers()
    registry.clear_caches()
    before = {name: read() for name, read in readers.items()}
    norm = registry._norm
    monkeypatch.setattr(registry, "_norm",
        lambda fn: norm(fn) + ("# edited" if fn is edited else ""))
    registry.build_transforms_fingerprint.cache_clear()
    registry.explicit_build_dependency_fingerprint.cache_clear()
    registry.framework_imports_fingerprint.cache_clear()
    try:
        after = {name: read() for name, read in readers.items()}
        assert all(before.values())
        return {name for name in before if before[name] != after[name]}
    finally:
        monkeypatch.undo()
        registry.clear_caches()


def test_parser_edit_reaches_only_the_scoped_crop_consumers(monkeypatch):
    assert _moved_by_noop_edit(monkeypatch, dates.parse_datetime) == {
        "R1", "R2", "R3", "UPD", "SDD", "W5", "TZA",
        "Malawi 2016 owner", "other country aggregate", "global dates",
    }


def test_a_noop_edit_elsewhere_moves_no_crop_month_consumer(monkeypatch):
    """Negative control (GH #2097): a no-op edit to the YAML-path date writer
    moves the calendar tables' fingerprint and no crop_production hash."""
    assert _moved_by_noop_edit(monkeypatch, dates.assign_datetime) == {"global dates"}


def _tanzania_moves(monkeypatch, edited):
    """Every Tanzania table and wave hash, before and after a no-op edit."""
    t = Country("Tanzania", preload_panel_ids=False)
    tables, waves = list(t.data_scheme), list(t.waves)

    def read():
        return ({tab: t._table_cache_hash(tab, waves) for tab in tables},
                {(w, tab): t[w]._input_hash(tab) for w in waves for tab in tables})

    registry.clear_caches()
    before = read()
    norm = registry._norm
    monkeypatch.setattr(registry, "_norm",
        lambda fn: norm(fn) + ("# edited" if fn is edited else ""))
    registry.build_transforms_fingerprint.cache_clear()
    registry.explicit_build_dependency_fingerprint.cache_clear()
    registry.framework_imports_fingerprint.cache_clear()
    try:
        after = read()
    finally:
        monkeypatch.undo()
        registry.clear_caches()
    assert all(before[0].values()) and len(before[0]) > 20
    return ({k for k in before[0] if before[0][k] != after[0][k]},
            {k for k in before[1] if before[1][k] != after[1][k]})


def test_parser_edit_moves_exactly_crop_and_calendar_tables(monkeypatch):
    """GH #2097 (ruling 2026-12-22): swept over every Tanzania table, a no-op
    parser edit moves crop_production (the registered month operands, all six
    waves) and interview_date (a calendar table, as before), and nothing
    else; a no-op edit to the YAML-path writer moves only interview_date."""
    tables, waves = _tanzania_moves(monkeypatch, dates.parse_datetime)
    assert tables == {"crop_production", "interview_date"}
    assert {tab for _, tab in waves} == tables
    assert {w for w, tab in waves if tab == "crop_production"} == {
        "2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"}
    tables, waves = _tanzania_moves(monkeypatch, dates.assign_datetime)
    assert tables == {"interview_date"}
    assert {tab for _, tab in waves} == {"interview_date"}


def test_edit_to_empty_receipt_writer_keeps_other_tanzania_hashes(monkeypatch):
    from lsms_library import _build_registry as R, country as C, datetime_parse as DP

    c = C.Country("Tanzania", preload_panel_ids=False)
    readers = {
        "crop Country": lambda: c._table_cache_hash("crop_production", c.waves),
        "sample Country": lambda: c._table_cache_hash("sample", c.waves),
        "global framework": R.build_transforms_fingerprint,
    }
    for w in ("2014-15", "2019-20", "2020-21"):
        for table in ("crop_production", "sample"):
            readers[f"{w} {table}"] = lambda w=w, t=table: c[w]._input_hash(t)
    writer = DP._record_empty_tanzania_crop_month
    try:
        R.clear_caches()
        original = {key: reader() for key, reader in readers.items()}
        old_norm = R._norm
        with monkeypatch.context() as patch:
            patch.setattr(R, "_norm", lambda fn: old_norm(fn) +
                          ("#empty-receipt-writer-edit" if fn is writer else ""))
            R.build_transforms_fingerprint.cache_clear()
            R.explicit_build_dependency_fingerprint.cache_clear()
            R.framework_imports_fingerprint.cache_clear()
            changed = {key for key, reader in readers.items() if reader() != original[key]}
        assert all(original.values())
        # GH #2097: internal_month_operand_fingerprint folds the writer into
        # every registered Tanzania crop wave, the four NPS rounds included,
        # though only the modern builder calls it (conservative; no other
        # table moves).
        assert changed == {"crop Country", "2014-15 crop_production",
                           "2019-20 crop_production", "2020-21 crop_production"}
    finally:
        R.clear_caches()
