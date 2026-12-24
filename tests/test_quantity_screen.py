"""SITE Q -- the present, non-null, impossible value (GH #857).

What these tests pin, and why each one is here rather than being obvious:

* the rule fires on a LONE extreme and stays silent on a merely large one, on a
  thin cell, and on a cell with no scale (a zero reference);
* the audit **returns its input frame unchanged** -- the whole design rests on
  "count, never clip", so a mutation is a correctness failure, not a style one;
* the strict lever is its OWN, and neither of the other two arms it;
* the module is not folded into any build fingerprint, so re-wording a warning
  cannot cold-rebuild the corpus;
* and the real Tanzania 2020-21 rows GH #857 names actually fire -- skipped
  cleanly, never silently passed, when the warm parquet is not on this machine.

The synthetic frames are built to the shapes measured in the corpus, not to
shapes that make the rule look good.  ``tests/test_crop_kg_factor.py`` is the
sibling for the factor half of the same "count, never clip" contract.
"""

from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library.quantity_audit import (
    QUANTITY_MIN_CELL,
    QUANTITY_OUTLIER_K,
    QUANTITY_REFERENCE_FLOOR,
    QUANTITY_REFERENCE_QUANTILE,
    QuantityImplausibleError,
    QuantityImplausibleWarning,
    _clear_quantity_reports,
    audit_quantities,
    check_quantities,
    quantity_reports,
)


@pytest.fixture(autouse=True)
def _clean_ledger_and_env(monkeypatch):
    """The report ledger is process-wide; a test asserting on it must not
    inherit another test's findings.  Strict mode likewise must not leak."""
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    _clear_quantity_reports()
    yield
    _clear_quantity_reports()


def _cell(n=60, wave="2020-21", unit="kg", crop="Coconuts", base=100.0,
          extras=()):
    """A ``crop_production``-shaped cell: *n* ordinary rows plus *extras*.

    Index ``(t, i, plot, j)`` with ``u`` as a COLUMN -- Tanzania's shape, one
    of the three the corpus actually ships (see ``_AXES``).
    """
    rows = [{"t": wave, "i": f"hh{k:04d}", "plot": "1", "j": crop,
             "u": unit, "Quantity": base * (1 + k % 10)} for k in range(n)]
    rows += list(extras)
    return pd.DataFrame(rows).set_index(["t", "i", "plot", "j"])


def _outlier(value, i="hh9999", crop="Coconuts", unit="kg", wave="2020-21"):
    return {"t": wave, "i": i, "plot": "1", "j": crop, "u": unit,
            "Quantity": value}


def _audit(df):
    return audit_quantities(df, "Quantity", country="Testland",
                            table="crop_production")


# ---------------------------------------------------------------------------
# Fires
# ---------------------------------------------------------------------------

def test_a_lone_extreme_in_a_healthy_cell_is_reported():
    """The Tanzania coconut shape, scaled down: a cell of ordinary harvests
    with one row four orders of magnitude above them."""
    reports = _audit(_cell(extras=[_outlier(7_500_000.0)]))
    assert len(reports) == 1
    report = reports[0]
    assert report["n_implausible"] == 1
    assert report["wave"] == "2020-21"
    offender = report["offenders"][0]
    assert offender["i"] == "hh9999" and offender["j"] == "Coconuts"
    assert offender["u"] == "kg" and offender["value"] == 7_500_000.0
    assert offender["ratio"] > QUANTITY_OUTLIER_K


def test_the_report_names_the_row_not_merely_the_count():
    """A count alone is not actionable: #857 asks for household, plot, crop,
    unit and wave, because the fix is always in one wave's source column."""
    report = _audit(_cell(extras=[_outlier(9e6, i="hh-named")]))[0]
    offender = report["offenders"][0]
    assert set(offender) >= {"i", "plot", "j", "u", "value", "reference",
                             "ratio", "rung"}
    assert offender["i"] == "hh-named"
    assert report["country"] == "Testland" and report["table"] == "crop_production"


def test_each_wave_gets_its_own_report():
    """Waves are graded separately everywhere else in the library; a finding
    that spans two of them is two findings."""
    df = pd.concat([_cell(extras=[_outlier(9e6)]),
                    _cell(wave="2019-20",
                          extras=[_outlier(9e6, wave="2019-20")])])
    waves = sorted(r["wave"] for r in _audit(df))
    assert waves == ["2019-20", "2020-21"]


def test_several_offenders_in_one_wave_are_one_report_not_one_each():
    """One warning per (country, table, wave).  A warning per row would bury
    the finding in exactly the way ``null_read_audit``'s per-column form did
    (884 of 887 firings were noise)."""
    df = _cell(extras=[_outlier(9e6, i="a"), _outlier(8e6, i="b")])
    reports = _audit(df)
    assert len(reports) == 1 and reports[0]["n_implausible"] == 2
    assert [o["i"] for o in reports[0]["offenders"]] == ["a", "b"]  # by ratio


# ---------------------------------------------------------------------------
# Does not fire
# ---------------------------------------------------------------------------

def test_a_merely_large_value_is_silent():
    """Ten times the 90th percentile is a big harvest, not an impossible one.
    The threshold is 100x and the guard must respect it."""
    assert _audit(_cell(extras=[_outlier(10_000.0)])) == []


def test_a_thin_cell_cannot_manufacture_a_reference():
    """Fewer than QUANTITY_MIN_CELL comparable rows at every rung of the
    ladder means no judgement -- silence, not a guess."""
    df = _cell(n=QUANTITY_MIN_CELL - 5, extras=[_outlier(9e9)])
    assert _audit(df) == []


def test_a_cell_with_no_scale_is_silent():
    """A cell whose 90th percentile is zero carries no scale, so it cannot
    support a plausibility judgement.  Measured cost of omitting this guard:
    six Malawi rows of 2-30 units fired at ratio ``inf`` -- a 2 kg cassava
    harvest named as implausible.  Since GH #1259 the cell is silenced one
    step earlier: its single positive row is below ``QUANTITY_MIN_CELL``
    positive values at every rung, so no reference is formed at all."""
    df = _cell(base=0.0, extras=[_outlier(30.0)])
    assert _audit(df) == []


def test_nulls_and_infinities_are_not_outliers():
    df = _cell(extras=[_outlier(np.nan), _outlier(np.inf, i="hh-inf")])
    reports = _audit(df)
    named = {o["i"] for r in reports for o in r["offenders"]}
    assert "hh9999" not in named  # the NaN row


def test_a_healthy_frame_is_silent():
    assert _audit(_cell()) == []


def test_a_frame_without_the_column_is_not_this_guards_business():
    df = _cell().drop(columns=["Quantity"])
    assert _audit(df) == []
    assert audit_quantities(pd.DataFrame(), "Quantity", country="T",
                            table="crop_production") == []


def test_an_unscreened_table_is_not_audited():
    """``_SCREENED_COLUMNS`` is a registry of what is LOOKED AT, and a table
    that is not in it costs one dictionary lookup.  (``food_acquired`` USED to
    be the stand-in for an unscreened table here; GH #884 screened it, so the
    stand-in is now a NAME NO REAL TABLE CAN CARRY -- a screened-in-future
    real table such as ``livestock`` would break this test for an unrelated
    reason, which is exactly what happened to ``food_acquired``.)"""
    df = _cell(extras=[_outlier(9e9)])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert check_quantities(df, country="T",
                                table="not_a_screened_table") is df
    assert not [w for w in caught
                if issubclass(w.category, QuantityImplausibleWarning)]


def test_food_acquired_quantity_is_screened_and_never_altered():
    """GH #884: the extension the registry comment had promised.  A
    ``food_acquired``-shaped frame -- index ``(t, i, j, u, s)``, the shape the
    corpus actually ships -- fires on the #874 Ethiopia signature (a 1,400,000
    Tuba row beside a 1,400 Gram row), files under ``table='food_acquired'``,
    and returns the input object with every value intact."""
    rows = [{"t": "2011-12", "i": f"hh{k:04d}", "j": "Onion", "u": "Gram",
             "s": "purchased", "Quantity": 100.0 * (1 + k % 10)}
            for k in range(60)]
    rows.append({"t": "2011-12", "i": "hh-slip", "j": "Onion", "u": "Tuba",
                 "s": "purchased", "Quantity": 1_400_000.0})
    df = pd.DataFrame(rows).set_index(["t", "i", "j", "u", "s"])
    before = df["Quantity"].to_numpy(dtype="float64", na_value=np.nan).copy()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = check_quantities(df, country="Ethiopia", table="food_acquired")
    assert out is df
    assert np.array_equal(
        before, df["Quantity"].to_numpy(dtype="float64", na_value=np.nan))
    reports = quantity_reports(country="Ethiopia", table="food_acquired")
    assert reports, "food_acquired must be in _SCREENED_COLUMNS (GH #884)"
    report = reports[0]
    assert report["wave"] == "2011-12"
    offender = report["offenders"][0]
    assert offender["i"] == "hh-slip" and offender["u"] == "Tuba"
    assert offender["value"] == 1_400_000.0


# ---------------------------------------------------------------------------
# Count, never clip
# ---------------------------------------------------------------------------

def test_the_audit_returns_its_input_object_and_changes_no_value():
    """The load-bearing contract.  ``_screen_reported_factors`` states it for
    the factor half: "A rejected value is NEVER clipped or rescaled -- inventing
    a weight is the failure this whole design exists to avoid.\""""
    df = _cell(extras=[_outlier(7.5e6)])
    before = df["Quantity"].to_numpy(dtype="float64", na_value=np.nan).copy()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = check_quantities(df, country="T", table="crop_production")
    assert out is df
    after = df["Quantity"].to_numpy(dtype="float64", na_value=np.nan)
    assert np.array_equal(before, after)
    assert df["Quantity"].max() == 7.5e6, "the offending value was altered"


def test_a_nullable_masked_dtype_does_not_break_the_comparison():
    """``Quantity`` arrives as ``Float64`` from the real parquets, and a bare
    ``>`` between a masked array and a float array yields ``pd.NA`` rather than
    ``False``.  Hit twice while measuring; pinned so it stays fixed."""
    df = _cell(extras=[_outlier(7.5e6)])
    df["Quantity"] = df["Quantity"].astype("Float64")
    reports = _audit(df)
    assert len(reports) == 1 and reports[0]["n_implausible"] == 1


# ---------------------------------------------------------------------------
# The reference statistic -- why p90 and not p99
# ---------------------------------------------------------------------------

def test_p90_survives_the_second_outlier_where_p99_does_not():
    """Tanzania's ``(2020-21, kg, Timber)`` cell, n=37, reproduced: p99 is
    2,632,000 (66% of the very row under test), p95 is 70,800 (dragged up by
    the SECOND outlier at 200,000) and p90 is 23,088 (clean).

    This is the measurement that chose ``QUANTITY_REFERENCE_QUANTILE``.  Under
    a p99 reference the 4,000,000 kg row does not fire at any threshold that
    leaves the rest of the corpus quiet.
    """
    tail = [3500., 3600., 10200., 15000., 16200., 18480., 30000., 38500.]
    values = ([600.0] * (37 - len(tail) - 2) + tail + [200_000., 4_000_000.])
    cell = pd.Series(values, dtype="float64")
    assert cell.quantile(0.99) > 2e6            # eaten by the row under test
    assert cell.quantile(0.95) > 5e4            # eaten by the second outlier
    assert cell.quantile(0.90) == pytest.approx(23_088.0)
    assert 4_000_000.0 / cell.quantile(QUANTITY_REFERENCE_QUANTILE) > QUANTITY_OUTLIER_K
    assert 4_000_000.0 / cell.quantile(0.99) < QUANTITY_OUTLIER_K


def test_group_quantile_matches_pandas():
    """The hand-rolled group quantile IS ``Series.quantile``'s arithmetic.

    ``_group_stats`` exists only because the pandas spelling cost 196 ms on
    Uganda on the read path.  A faster statistic that is a DIFFERENT statistic
    would silently move every threshold in the module, so this pins the two
    together on random data with ragged groups, ties, NaN and infinities --
    except that non-finite values are excluded here BY DESIGN (an infinity is
    not a measurement and may not define the scale others are judged against),
    so the pandas side is asked the same question about the finite rows.
    """
    from lsms_library.quantity_audit import _group_stats

    rng = np.random.default_rng(0)
    n = 4000
    codes = rng.integers(0, 40, n).astype(np.int64)
    values = rng.lognormal(3, 2, n)
    values[rng.integers(0, n, 200)] = np.nan
    values[rng.integers(0, n, 5)] = np.inf
    values[rng.integers(0, n, 50)] = 0.0

    stat, size = _group_stats(values, codes, QUANTITY_REFERENCE_QUANTILE)

    finite = pd.Series(values).where(np.isfinite(values))
    grouped = finite.groupby(codes)
    want_stat = grouped.transform("quantile", QUANTITY_REFERENCE_QUANTILE)
    want_size = grouped.transform("count")
    assert np.allclose(stat, want_stat.to_numpy(dtype="float64"),
                       equal_nan=True)
    assert np.array_equal(size, want_size.to_numpy(dtype="int64"))


def test_a_non_finite_value_does_not_define_the_scale():
    """An infinity in the cell must not become the reference other rows are
    judged against -- it is not a measurement."""
    from lsms_library.quantity_audit import _group_stats

    values = np.array([1.0, 2.0, 3.0, np.inf, np.nan])
    codes = np.zeros(5, dtype=np.int64)
    stat, size = _group_stats(values, codes, 0.90)
    assert size[0] == 3 and np.isfinite(stat[0])


def test_the_reference_floor_lifts_a_sub_unit_cell():
    """A p90 below one native unit is not a reference (see
    :data:`QUANTITY_REFERENCE_FLOOR`).  Uganda 2010-11 pooled every crop
    sharing ``u='Others specify'`` into a cell with p90 = 0.6 and named eight
    ordinary harvests at 66x to 500x it; the floor removed four of the eight
    and divided the rest by their true size rather than by 0.6."""
    df = _cell(n=60, base=0.02, extras=[_outlier(80.0)])   # p90 well below 1
    reports = _audit(df)
    assert reports == [], "80 units against a floor of 1.0 is 80x, under K"
    report = _audit(_cell(n=60, base=0.02, extras=[_outlier(150.0)]))[0]
    assert report["offenders"][0]["reference"] == QUANTITY_REFERENCE_FLOOR
    assert report["offenders"][0]["ratio"] == 150.0


def test_the_ladder_falls_back_but_never_pools_across_waves():
    """A crop too thin to judge on its own borrows the wave's UNIT cell, not
    another wave's -- ``_survey_median_factors``' rule: a thin module does not
    borrow a thick one's licence."""
    df = pd.concat([
        _cell(n=60, crop="Common"),
        _cell(n=5, crop="Rare", extras=[_outlier(9e6, crop="Rare")]),
    ])
    report = _audit(df)[0]
    assert report["offenders"][0]["rung"] == "t,u"
    keys = {r["rung"] for rep in _audit(df) for r in rep["offenders"]}
    assert "u,j" not in keys, "a rung without t would pool across waves"


# ---------------------------------------------------------------------------
# Zeros never define the scale (GH #1259)
# ---------------------------------------------------------------------------

#: Tanzania's ``(2020-21, kg, Timber)`` positive values, as pinned by
#: ``test_p90_survives_the_second_outlier_where_p99_does_not``: 37 rows, p90
#: 23,088, with the 200,000 kg row and the 4,000,000 kg row GH #857 names.
_TIMBER_POSITIVE = ([600.0] * 27
                    + [3500., 3600., 10200., 15000., 16200., 18480., 30000.,
                       38500.]
                    + [200_000., 4_000_000.])


def _rows(values, crop="Timber", unit="kg", wave="2020-21", prefix="hh"):
    return [{"t": wave, "i": f"{prefix}{k:04d}", "plot": "1", "j": crop,
             "u": unit, "Quantity": v} for k, v in enumerate(values)]


def _frame(rows):
    return pd.DataFrame(rows).set_index(["t", "i", "plot", "j"])


def _offenders(df):
    return {(o["i"], o["j"], o["value"], o["reference"], o["rung"])
            for r in _audit(df) for o in r["offenders"]}


def test_recorded_zeros_do_not_collapse_the_reference():
    """GH #1259's own cell.  PR #1263 serves Tanzania's recorded "not harvested
    in the last 12 months" answers as explicit ``Quantity = 0, u = kg``, which
    put 309 zeros beside Timber's 37 harvests.  Counted in the quantile, the
    zeros dragged the reference from 23,088 kg to 17 and ordinary harvests
    fired.  A zero says the household did not harvest; it says nothing about
    how large a harvest in this cell is, so it may not define the scale.

    Here the same 37 positive values sit under 309 zeros: the reference must
    be the positive rows' own p90 (23,088, exactly as with no zeros at all),
    the 4,000,000 kg row must still fire, and the 200,000 kg row -- 8.7x that
    reference -- must not.  Counting the zeros, the reference is 600 and the
    200,000 kg row is named at 333x."""
    df = _frame(_rows([0.0] * 309 + _TIMBER_POSITIVE))
    reports = _audit(df)
    assert len(reports) == 1
    offenders = reports[0]["offenders"]
    assert [o["value"] for o in offenders] == [4_000_000.0], offenders
    assert offenders[0]["reference"] == pytest.approx(23_088.0)
    assert offenders[0]["rung"] == "t,u,j"

    # ... and the audit still changes nothing, zeros included.
    before = df["Quantity"].to_numpy(dtype="float64").copy()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert check_quantities(df, country="T", table="crop_production") is df
    assert np.array_equal(before, df["Quantity"].to_numpy(dtype="float64"))
    assert int((df["Quantity"] == 0).sum()) == 309


def test_zeros_cannot_pad_a_thin_cell_over_the_floor():
    """``QUANTITY_MIN_CELL`` exists because a thin cell cannot manufacture a
    reference.  Zeros must not be able to supply the bulk: a cell of 300 zeros
    and 5 harvests holds 5 measurements of scale, not 305.

    The discriminating shape is a cell the zeros carry OVER the floor without
    swamping its quantile: 20 zeros + 25 harvests + one extreme.  Counting the
    zeros it has 46 rows and a p90 of 850, and the extreme fires; counting
    measurements it has 26, below the floor at every rung, so it is not
    judged -- silence, not a guess."""
    harvests = [100.0 * (1 + k % 10) for k in range(25)]
    df = _frame(_rows([0.0] * 20 + harvests + [1_000_000.0]))
    assert len(df) >= QUANTITY_MIN_CELL
    assert int((df["Quantity"] > 0).sum()) < QUANTITY_MIN_CELL
    assert _audit(df) == []


def test_a_zero_padded_crop_falls_to_its_wave_unit_cell():
    """The ladder consequence of counting only measurements.  A crop with 20
    zeros, 9 harvests and one extreme has 30 rows but 10 measurements, so its
    own ``(t, u, j)`` cell no longer qualifies and the row is judged on the
    wave's ``(t, u)`` cell -- the same fall-through a crop with 10 rows and no
    zeros gets.  Counting the zeros, it was judged against itself."""
    common = _rows([100.0 * (1 + k % 10) for k in range(60)], crop="Common",
                   prefix="c")
    rare = _rows([0.0] * 20 + [100.0 * (1 + k) for k in range(9)]
                 + [9_000_000.0], crop="Rare", prefix="r")
    df = _frame(common + rare)
    reports = _audit(df)
    assert len(reports) == 1
    (offender,) = reports[0]["offenders"]
    assert offender["j"] == "Rare" and offender["value"] == 9_000_000.0
    assert offender["rung"] == "t,u"


def test_the_audit_ignores_zero_rows_entirely():
    """The rule stated as an invariant: auditing a frame names exactly the
    rows, references and rungs that auditing its strictly positive rows
    names.  A zero is never judged (it cannot exceed a positive reference)
    and, since GH #1259, never judges either.  PR #1263's re-formed Tanzania
    pin is built on exactly this comparison."""
    rng = np.random.default_rng(1259)
    rows = _rows([0.0] * 309 + _TIMBER_POSITIVE)
    rows += _rows([0.0] * 20 + [100.0 * (1 + k % 10) for k in range(25)]
                  + [1_000_000.0], crop="Thin", prefix="t")
    for crop, zeros in (("Maize", 0.05), ("Beans", 0.5), ("Cassava", 0.85)):
        n = 200
        values = rng.lognormal(5, 1.5, n)
        values[rng.random(n) < zeros] = 0.0
        values[:2] = [values.max() * 500, 0.0]
        rows += _rows(list(values), crop=crop, prefix=crop[:2])
    df = _frame(rows)
    q = df["Quantity"]
    with_zeros, without = _offenders(df), _offenders(df[q > 0])
    assert without, "the probe frame must name something"
    assert with_zeros == without


# ---------------------------------------------------------------------------
# Strict mode -- its own lever, same spelling as the other two
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "Yes"])
@pytest.mark.usefixtures("site_q_detail")
def test_quantity_strict_spellings_are_fatal(monkeypatch, value):
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", value)
    with pytest.raises(QuantityImplausibleError, match="Coconuts"):
        check_quantities(_cell(extras=[_outlier(9e6)]), country="T",
                         table="crop_production")


@pytest.mark.parametrize("value", ["", "0", "false", "no"])
def test_quantity_strict_off_spellings_only_warn(monkeypatch, value):
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", value)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        check_quantities(_cell(extras=[_outlier(9e6)]), country="T",
                         table="crop_production")
    assert [w for w in caught
            if issubclass(w.category, QuantityImplausibleWarning)]


@pytest.mark.parametrize("lever", ["LSMS_READ_STRICT", "LSMS_GRAIN_STRICT"])
def test_the_other_levers_do_not_arm_this_guard(monkeypatch, lever):
    """Three concerns, three levers.  A destroyed row, an empty column and an
    impossible value ratchet separately -- a maintainer turning one on in CI
    must not be handed the other two in the same flip."""
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    monkeypatch.setenv(lever, "1")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        check_quantities(_cell(extras=[_outlier(9e6)]), country="T",
                         table="crop_production")
    assert [w for w in caught
            if issubclass(w.category, QuantityImplausibleWarning)]


# ---------------------------------------------------------------------------
# The ledger and its accessor
# ---------------------------------------------------------------------------

def test_quantity_reports_drains_what_was_filed():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        check_quantities(_cell(extras=[_outlier(9e6)]), country="Testland",
                         table="crop_production")
    assert quantity_reports() and quantity_reports(country="Testland")
    assert quantity_reports(country="Elsewhere") == []
    assert quantity_reports(table="food_acquired") == []
    report = quantity_reports(country="Testland", table="crop_production")[0]
    assert report["offenders"][0]["value"] == 9e6


def test_a_report_is_filed_once_not_once_per_emission():
    df = _cell(extras=[_outlier(9e6)])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        check_quantities(df, country="Testland", table="crop_production")
        check_quantities(df, country="Testland", table="crop_production")
    assert len(quantity_reports(country="Testland")) == 1


@pytest.mark.usefixtures("site_q_detail")
def test_the_message_names_country_table_wave_and_the_lever():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        check_quantities(_cell(extras=[_outlier(9e6)]), country="Testland",
                         table="crop_production")
    msg = str(caught[0].message)
    for token in ("Testland", "crop_production", "2020-21", "Coconuts",
                  "LSMS_QUANTITY_STRICT", "NOTHING HAS BEEN CHANGED"):
        assert token in msg, f"{token!r} missing from the warning"


@pytest.mark.usefixtures("site_q_detail")
def test_a_sold_kilogram_total_is_not_printed_as_a_count_of_the_harvest_unit():
    """GH #1560 red team F2.  ``Quantity_sold_kg`` is a kilogram TOTAL screened in
    the row's HARVEST-unit cell; ``u=Sac (100 Kg) 1,150,000`` read as 1,150,000
    sacks.  The message now says kilograms sold and names the unit ``harvest_u``.
    Wording only: the structured report is what it was, and ``Quantity`` on the
    same frame keeps its old wording (the control)."""
    rows = [{"t": "2021-22", "i": f"hh{k:04d}", "plot": "1", "j": "Arachide",
             "u": "Sac (100 Kg)", "Quantity": 10.0 * (1 + k % 10),
             "Quantity_sold_kg": 100.0 * (1 + k % 10)} for k in range(60)]
    rows.append({"t": "2021-22", "i": "hh9999", "plot": "1", "j": "Arachide",
                 "u": "Sac (100 Kg)", "Quantity": 9e6, "Quantity_sold_kg": 1.15e6})
    df = pd.DataFrame(rows).set_index(["t", "i", "plot", "j"])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        check_quantities(df, country="Testland", table="crop_production")
    by_column = {}
    for w in caught:
        text = str(w.message)
        if issubclass(w.category, QuantityImplausibleWarning) and "report a '" in text:
            by_column[text.split("report a '", 1)[1].split("'", 1)[0]] = text
    sold = by_column["Quantity_sold_kg"]
    assert "harvest_u=Sac (100 Kg) 1,150,000 kg sold (x" in sold
    assert "TOTAL kilograms sold" in sold and "not the sale's Unit_sold" in sold
    assert "cell keyed on t,harvest_u,j" in sold
    assert " u=Sac" not in sold
    control = by_column["Quantity"]
    assert " u=Sac (100 Kg) 9,000,000 (x" in control
    assert "cell keyed on t,u,j" in control and "kg sold" not in control
    assert "same wave, unit and crop" in control

    report = next(r for r in quantity_reports(country="Testland")
                  if r["column"] == "Quantity_sold_kg")
    offender = report["offenders"][0]
    assert (offender["u"], offender["rung"], offender["value"]) == (
        "Sac (100 Kg)", "t,u,j", 1.15e6)


def test_a_broken_audit_never_breaks_a_read(monkeypatch):
    """The read is the job.  A failure inside the audit must warn, not raise --
    and must still hand the frame back.  An instrument that fails silently and
    reports clean is the disease this module exists to cure, so the failure is
    announced rather than swallowed."""
    import lsms_library.quantity_audit as qa

    def boom(*_a, **_k):
        raise RuntimeError("boom")

    monkeypatch.setattr(qa, "audit_quantities", boom)
    df = _cell()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = check_quantities(df, country="T", table="crop_production")
    assert out is df
    assert any("could not run" in str(w.message) for w in caught)
    assert any(issubclass(w.category, QuantityImplausibleWarning)
               for w in caught)


# ---------------------------------------------------------------------------
# Cache -- a reworded warning must not cold-rebuild the corpus
# ---------------------------------------------------------------------------

#: A string that appears in ``quantity_audit``'s SOURCE and nowhere else in
#: the library, so "did the fingerprint walk reach this module" can be answered
#: by searching the fingerprint parts rather than by trusting a name.
# GH #1493: the ladder now takes its floors as arguments, so this names the
# constant its body still reads.
_SOURCE_TOKEN = "QUANTITY_MIN_CELL"

_EXCLUDED_ENTRY_POINTS = (
    "lsms_library.quantity_audit.check_quantities",
    "lsms_library.quantity_audit.audit_quantities",
    "lsms_library.quantity_audit.audit_uneven_plot_areas",
)


def _a_future_build_callable(df):
    """Stands in for a call site the exclusion actually has to defend against.

    A MODULE-LEVEL function referencing a MODULE-LEVEL name, because that is
    what ``_closure_parts`` can resolve: it walks ``co_names`` (globals) and
    does ``getattr(module, name)``.  A closure variable is invisible to it, so
    a nested definition would make the probe below vacuous in a second, subtler
    way than the test it replaces.
    """
    return check_quantities(df, country="X", table="crop_production")


def test_every_public_entry_point_is_declared_excluded():
    """The names, asserted directly.  ``check_quantities`` is the Site-Q hook
    and ``audit_quantities`` is its public measurement half; both are pure
    reporting and both must be excluded, so that a FUTURE call site on the
    build path (a wave script, ``grab_data``) cannot cold-rebuild the corpus
    when someone re-words a warning."""
    for name in _EXCLUDED_ENTRY_POINTS:
        assert name in R._EXCLUDED_CALLABLES, f"{name} not excluded"
    assert "_QUANTITY_LEDGER" in R._EXCLUDED_CONSTANTS


def test_the_module_source_is_absent_from_every_shipped_fingerprint():
    """No part of any real build fingerprint contains this module's source."""
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    assert parts, "the walk produced nothing -- the probe itself is broken"
    leaked = [p.split("=")[0] for p in parts
              if "quantity_audit" in p or _SOURCE_TOKEN in p]
    assert not leaked, f"quantity_audit source in the fingerprint: {leaked}"


def test_the_exclusion_is_what_keeps_it_out__and_this_test_can_fail(monkeypatch):
    """The previous version of this test was VACUOUS and shipped anyway.

    It walked the real ``_BUILD_TRANSFORMS``, whose only route to this module
    is through ``Country._finalize_result`` -- itself excluded -- so the walk
    stopped one step early and the assertion held whether or not the
    ``quantity_audit`` entries were present.  Removing them in-process changed
    nothing: ``leaked=[] n_parts=90`` both ways (red team, 2026-09-09).  A test
    that cannot fail is not a guard, and its failure message promised a repair
    it could never demand.

    This version exercises the mechanism the exclusion actually protects: a
    build-path callable that reaches ``check_quantities`` DIRECTLY, which is
    what a future wave-script call site would be.  With the exclusion in force
    the module's source stays out of the fingerprint; with it removed the same
    walk drags the source in -- so the assertion has a failing branch, and the
    test demonstrates both.
    """
    def walk():
        return R._closure_parts(_a_future_build_callable, set())

    with_exclusion = walk()
    assert not [p for p in with_exclusion if _SOURCE_TOKEN in p], (
        "the exclusion is not suppressing the module on a direct call site")

    monkeypatch.setattr(
        R, "_EXCLUDED_CALLABLES",
        R._EXCLUDED_CALLABLES - set(_EXCLUDED_ENTRY_POINTS))
    without_exclusion = walk()
    assert [p for p in without_exclusion if _SOURCE_TOKEN in p], (
        "with the exclusions REMOVED the walk still does not reach "
        "quantity_audit -- so this test is vacuous again and the exclusion "
        "entries are not doing what the comment in _build_registry says")
    assert len(without_exclusion) > len(with_exclusion)


def test_site_q_host_is_excluded_so_site_q_costs_no_invalidation():
    """Site Q lives in ``Country._finalize_result``, which is read-path and
    already excluded.  Moving the call to ``_aggregate_wave_data`` -- its
    obvious neighbour -- WOULD invalidate the whole corpus."""
    assert ("lsms_library.country.Country._finalize_result"
            in R._EXCLUDED_CALLABLES)
    assert "_QUANTITY_LEDGER" in R._EXCLUDED_CONSTANTS


# ---------------------------------------------------------------------------
# The real corpus instance
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_tanzania_2020_21_coconut_and_timber_rows_fire():
    """GH #857's own numbers, against the warm wave parquet.

    Skipped -- never silently passed -- when the parquet is not on this
    machine: building it here would be a corpus rebuild inside a unit test.
    Rebuild it with ``Country('Tanzania').crop_production()`` if you want this
    to run.
    """
    from lsms_library.paths import data_root

    path = (data_root() / "Tanzania" / "2020-21" / "_"
            / "crop_production.parquet")
    if not path.exists():
        pytest.skip(f"warm Tanzania 2020-21 crop_production absent ({path})")

    df = pd.read_parquet(path)
    reports = audit_quantities(df, "Quantity", country="Tanzania",
                               table="crop_production")
    assert len(reports) == 1, [r["wave"] for r in reports]
    report = reports[0]
    named = {(o["j"], o["value"]): o for o in report["offenders"]}

    # The four rows the issue cites, with the households it names.
    assert named[("Coconuts", 7_500_000.0)]["i"].startswith("9640-001")
    assert named[("Timber", 4_000_000.0)]["i"].startswith("2010-001")
    assert ("Other Fruits", 2_400_000.0) in named
    assert ("Ripe Bananas", 1_505_400.0) in named

    # ... and a bounded total, so a future rule change that turns the screen
    # into a firehose fails here rather than in someone's analysis.
    #
    # The bound is the set of offenders that survive a POSITIVE-ONLY
    # reference.  GH #637 (2026-10-23) made Tanzania's perennial "not
    # harvested in the past 12 months" answers explicit 0.0 kg rows, and the
    # screen's p90 then counted those zeros (Timber 2020-21: 309 of 346 rows),
    # which named 13 zero-driven rows on top -- the defect #1259, fixed by PR
    # #1266 (positive-only reference).  With #1266 merged the full-frame
    # audit IS the positive-reference set; until then it is a superset.  The
    # earlier "known excess" block that pinned those 13 rows is retired here,
    # as #1266 asks of whichever PR lands second.
    #
    # 14, not 13: the round-3 ruling (PR #1263) serves one row per native crop
    # code (``production_obs``) instead of summing the codes harmonize_crop
    # lumps.  The 2020-21 Other Fruits kg cell holds 1,662 positive rows
    # instead of 1,102, its p90 falls from 752.5 to 493.6 kg, so the lumped
    # 77,644 kg (72,400 + 5,244) is now the single code's 72,400 kg and one
    # 50,625 kg code (ratio 67 before) now crosses 100x.
    def _key(o):
        return (o["i"], o["plot"], o["j"], o["value"])

    named_all = {_key(o) for o in report["offenders"]}
    q = pd.to_numeric(df["Quantity"], errors="coerce")
    positive = df[~(q <= 0).fillna(False)]
    pos_reports = audit_quantities(positive, "Quantity", country="Tanzania",
                                   table="crop_production")
    assert len(pos_reports) == 1
    real = {_key(o) for o in pos_reports[0]["offenders"]}
    assert len(real) == 14, sorted((k[2], k[3]) for k in real)
    assert real <= named_all, "a positive-reference offender stopped firing"
    # GH #1457: a sale no plot holds adds a Farm-level row, which holds no harvest.
    # GH #2097 (S2-Q2): the short rains add 2020-21's 1,129 4B records
    # (12,676 -> 13,805); the 14 offenders above do not move.
    plots = df.reset_index()["plot_id"]
    assert report["rows"] - int((plots == "Farm-level").sum()) == 13_805
