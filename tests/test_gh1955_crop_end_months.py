"""Completion-month boundaries for #1955 items 1–2, on invented lines only.

The alternative inputs exercise the existing builders. They do not establish
the Uganda visit-B codebook or authorize serving a new Niger operand.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import datetime_parse
from lsms_library.countries.Niger._ import niger
from lsms_library.countries.Uganda._ import uganda


def _visit(visit):
    q = "a5" + visit.lower() + "q"
    production = "Production_ID" if visit == "A" else "Production2_ID"
    crop = next(k for k, v in uganda._crop_label_map().items() if pd.notna(v))
    return pd.DataFrame({
        "HHID": "synthetic", "parcelID": 1, "plotID": 2, "cropID": crop,
        production: [3, 3, 3, None],
        q + "6a": [8, np.nan, 2, np.nan], q + "6b": 1, q + "6c": 1, q + "6d": 1,
        q + "6e": 4, q + "6e_1": 2013,
        q + "6f": [12, 1, 13, 18] if visit == "A" else [13, 3, 27, 1],
        q + "6f_1": [2014, 2014, 2014, np.nan] if visit == "A"
                     else [2015, 2015, 2016, 2015],
        q + "7a": [np.nan, np.nan, 1, 1], q + "7b": 1, q + "7c": 1,
        "A5AQ7D" if visit == "A" else "a5bq7d": 1,
        q + "8": [np.nan, np.nan, 5, 7], q + "5_2": 2,
    }, index=[17, 1, 17, 5])  # Neither unique nor physical positions.


def _build(a, b):
    wave = "2015-16"
    a, b = uganda.restore_sale_value_2015_16(a, b)
    return uganda.crop_production_for_wave(
        wave, a, b, None, uganda.CROP_COLMAPS[wave],
        status=uganda.CROP_STATUS[wave], source_refs={"A": "fakeA", "B": "fakeB"})


def test_visit_local_months_keep_physical_line_and_reported_end_year():
    a, b = _visit("A"), _visit("B")
    base = _build(a, b)
    assert base.index.is_unique
    assert base.index.get_level_values("season").tolist() == ["A"] * 3 + ["B"] * 3
    assert base.index.get_level_values("production_obs").tolist() == [
        "reported:3/row:fakeA:0", "reported:3/row:fakeA:2", "missing-id:row:fakeA:3",
        "reported:3/row:fakeB:0", "reported:3/row:fakeB:2", "missing-id:row:fakeB:3"]
    assert base.harvest_month.tolist() == [12, pd.NA, pd.NA, pd.NA, pd.NA, 1]
    assert base.harvest_year.tolist() == [2014, 2014, pd.NA, 2015, 2016, 2015]
    # Deliberately different synthetic dictionaries for the same code 13.
    # Even a year disagreement must leave the recorded year alone.
    alt = _build(a.assign(a5aq6f=a.a5aq6f.map({12: 12, 13: 1, 18: 6})),
                 b.assign(a5bq6f=b.a5bq6f.map({13: 9, 27: 11, 1: 9})))
    assert alt.harvest_month.tolist() == [12, 1, 6, 9, 11, 9]
    pd.testing.assert_frame_equal(alt.drop(columns="harvest_month"),
                                  base.drop(columns="harvest_month"), check_exact=True)


@pytest.mark.parametrize("visit", ["A", "B"])
def test_missing_visit_end_never_uses_start_or_other_visit(visit):
    frames = {v: _visit(v) for v in ("A", "B")}
    field = "a5" + visit.lower() + "q6f"
    frames[visit] = frames[visit].drop(columns=field)
    with pytest.raises(uganda.CropColmapError, match=field):
        _build(frames["A"], frames["B"])


def test_ecvma2_month_option_keeps_unfinished_distinct_from_blank(monkeypatch):
    # Keep this hypothetical parse out of the producer ledger.
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    codes = pd.Series([1, 12, 99, np.nan, 0, 4.5, 13])
    with pytest.warns(datetime_parse.DatetimeParseWarning):
        end = datetime_parse.parse_datetime(
            codes, calendar="gregorian", kind="month", sentinels=[99])
    assert end.values.tolist() == [1, 12] + [pd.NA] * 5
    report, = end.reports
    assert (report["parsed"], report["sentinel"], report["missing"],
            report["out_of_range"]) == (2, 1, 1, 3)
    lines = pd.DataFrame({
        "i": "synthetic", "plot_id": list("abcdefg"), "crop": "Mil", "u": "Kg",
        "Quantity": np.nan, "Quantity_sold": np.nan, "Value_sold": np.nan,
        "harvest_start_month": [12, 10, 11, 2, 5, 7, 3],
    })
    before = niger._finish_crop_production(lines.copy(), "2014-15")
    after = niger._finish_crop_production(lines.assign(harvest_month=end.values), "2014-15")
    assert after.harvest_month.dtype == pd.Float64Dtype()
    assert after.harvest_month.tolist() == [1., 12.] + [pd.NA] * 5
    pd.testing.assert_frame_equal(after.drop(columns="harvest_month"),
                                  before.drop(columns="harvest_month"), check_exact=True)


def test_ecvma2_end_only_can_change_single_line_sale_support_in_both_directions():
    # Pair one has a single start. Pair two has no substantive line at all,
    # so both are possible under the existing all-hollow exception (#1457).
    lines = pd.DataFrame({
        "i": ["one", "one", "two", "two"], "crop": "Mil",
        "plot_id": ["a", "b", "c", "d"], "Quantity": np.nan,
        "harvest_start_month": [10, np.nan, np.nan, np.nan],
    })
    assert niger.served_harvest_lines(lines).tolist() == [True, False, True, True]
    with_end = lines.assign(harvest_month=[np.nan, 11, 12, np.nan])
    assert niger.served_harvest_lines(with_end).tolist() == [True, True, True, False]
    # The actual #1457 input reader currently reconstructs only the start.
    assert niger._HH_SALE_SOURCE["2014-15"]["harvest_start_month"] == "AS02EQ06A"


def test_ecvma2_unfinished_warning_depends_on_where_99_is_separated(monkeypatch):
    """Both options leave the month missing, with different strict-mode results."""
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    codes = pd.Series([1, 99, np.nan, 12])
    options = {"calendar": "gregorian", "kind": "month"}
    with pytest.warns(datetime_parse.DatetimeParseWarning):
        sentinel = datetime_parse.parse_datetime(codes, sentinels=[99], **options)
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with pytest.raises(datetime_parse.DatetimeParseError, match="sentinel=1"):
        datetime_parse.parse_datetime(codes, sentinels=[99], **options)
    separate = datetime_parse.parse_datetime(codes.mask(codes.eq(99)), **options)
    pd.testing.assert_series_equal(separate.values, sentinel.values)
    assert separate.reports[0]["missing"] == 2
    assert sentinel.reports[0]["missing"] == sentinel.reports[0]["sentinel"] == 1
