"""``crop_production.KgFactor`` and the layered factor in ``harvest_kg``.

``KgFactor`` is the kilograms-per-unit the INSTRUMENT reports for a harvest
row (UNPS ``a5?q6d``, "conversion factor into kg").  ``harvest_kg`` prefers
it over the library's inferred unit->kg factor, on the same principle by
which ``food_acquired``'s exact per-row ``Quantity_kg`` already beats an
inferred factor (``transformations.conversion_to_kgs`` lines ~866-872,
``food_quantities_from_acquired`` ~1306-1311).

The load-bearing test in this module is the FIRST one: a frame with no
``KgFactor`` column must reproduce the pre-change output exactly, because
every country in the corpus is such a frame today.  It is pinned twice --
structurally here against the old algorithm, and empirically against Uganda's
warm build at the bottom of the file.

Schema facts are READ from ``lsms_library/data_info.yml``, never hardcoded
(CLAUDE.md, "Canonical Schema").
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml
from pandas.testing import assert_frame_equal
from tests.released_data import names_no_household, same_numbers

from lsms_library.transformations import (
    KG_FACTOR_DISAGREEMENT_TOLERANCE,
    KG_FACTOR_LAYERS,
    KG_FACTOR_MAX,
    SURVEY_MEDIAN_MIN_REPORTS,
    U_UNKNOWN,
    _kg_factor_series,
    harvest_kg,
    harvest_kg_factors,
)

_DATA_INFO = Path(__file__).resolve().parent.parent / "lsms_library" / "data_info.yml"

# 'kg' is in KNOWN_METRIC (factor 1.0); 'sack' / 'basket' / 'drum' name no
# metric content, so the inferred layer cannot resolve them -- and with no
# Expenditure column the price-ratio branch never fires either.
KNOWN_UNIT = "kg"
UNKNOWN_UNITS = ("sack", "basket", "drum")
# 'pound' is in KNOWN_METRIC (0.453592) and is NOT the kilogram unit, so the
# reported and metric layers can both have a value on the same row without
# tripping the "a Kg row must weigh 1" rule.  (It was the `inferred` layer
# until GH #929 split the READ half of it out; every resolvable unit in this
# file's fixtures is metric, so none of them exercises price-ratio inference.)
POUND, POUND_KG = "pound", 0.453592


def _frame(rows, *, with_kgfactor=True):
    """Build a minimal crop_production-shaped frame.

    Each row is ``(t, i, plot, j, u, condition, season, Quantity, KgFactor)``.
    """
    cols = ["t", "i", "plot", "j", "u", "condition", "season",
            "Quantity", "KgFactor"]
    df = pd.DataFrame(rows, columns=cols)
    # ``.to_numpy()`` matters: handing pandas a Series here would make it
    # ALIGN the Series' RangeIndex against the MultiIndex below and quietly
    # produce an all-NaN column, which turns several of these tests vacuous.
    data = {"Quantity": df["Quantity"].astype(float).to_numpy()}
    if with_kgfactor:
        data["KgFactor"] = df["KgFactor"].astype(float).to_numpy()
    return pd.DataFrame(
        data,
        index=pd.MultiIndex.from_frame(
            df[["t", "i", "plot", "j", "u", "condition", "season"]]),
    )


def _legacy_harvest_kg(df):
    """The pre-change algorithm, spelled out: Quantity x inferred factor.

    The frames here are keyed with the legacy ``plot`` spelling (Uganda's);
    ``harvest_kg`` emits the canonical ``plot_id`` whichever it was handed
    (@ligon, 2026-09-10), so the reference implementation renames to match.
    That is a level NAME, not a value -- ``assert_frame_equal`` still compares
    every key and every kilogram.
    """
    qty = pd.to_numeric(df["Quantity"], errors="coerce")
    kg = qty * _kg_factor_series(df)
    out = pd.DataFrame({"Harvest_kg": kg}).replace(0, np.nan).dropna()
    res = out.groupby(["t", "i", "plot", "j"]).sum()
    return res.rename_axis(index={"plot": "plot_id"})


# ---------------------------------------------------------------------------
# The invariant: no KgFactor column -> nothing changed
# ---------------------------------------------------------------------------

BASE_ROWS = [
    ("2019-20", "h1", "h1-1-1", "Maize", KNOWN_UNIT, "dried", "A", 40.0, np.nan),
    ("2019-20", "h1", "h1-1-1", "Beans", "sack", "dried", "A", 2.0, np.nan),
    ("2019-20", "h2", "h2-1-1", "Maize", "basket", "fresh", "B", 3.0, np.nan),
    ("2019-20", "h2", "h2-1-1", "Maize", KNOWN_UNIT, "dried", "B", 10.0, np.nan),
]


def test_frame_without_kgfactor_reproduces_the_old_algorithm():
    df = _frame(BASE_ROWS, with_kgfactor=False)
    assert "KgFactor" not in df.columns
    assert_frame_equal(harvest_kg(df), _legacy_harvest_kg(df))


def test_all_nan_kgfactor_column_changes_nothing():
    """Declaring the column but never filling it must be a no-op."""
    without = harvest_kg(_frame(BASE_ROWS, with_kgfactor=False))
    with_col = harvest_kg(_frame(BASE_ROWS, with_kgfactor=True))
    assert_frame_equal(without, with_col)


def test_only_the_bottom_layers_act_without_reports():
    """No report -> the ladder falls through to the unit-derived layers.

    Named for the layers rather than for `inferred` since GH #929: BASE_ROWS'
    resolvable unit is `kg`, which is READ from KNOWN_METRIC, so it lands in
    `metric`.  `inferred` (price-ratio) is asserted to be 0 here, which is the
    substantive claim -- nothing in this fixture is guessed.
    """
    f = harvest_kg_factors(_frame(BASE_ROWS, with_kgfactor=False))
    # `declared` (GH #931) is 0: a bare frame carries no `unit_kg` record.
    # `survey_kg` and `survey_kg_zero` (GH #1436) are 0: it has no `Quantity_kg`.
    assert f.attrs["kg_factor_sources"] == {
        "survey_kg": 0, "reported": 0, "shipped": 0, "survey_median": 0, "metric": 2,
        "inferred": 0, "price_implied": 0, "none": 2, "reported_implausible": 0,
        "shipped_implausible": 0, "shipped_matched": 0, "declared": 0,
        "survey_kg_zero": 0}


def test_returned_frame_carries_only_harvest_kg():
    """``yield_kg`` does ``harvest_kg(...).reset_index()`` then arithmetic.

    Provenance must therefore live on ``attrs`` / the companion function and
    never as an extra column on this frame.
    """
    res = harvest_kg(_frame(BASE_ROWS))
    assert list(res.columns) == ["Harvest_kg"]


# ---------------------------------------------------------------------------
# Layer (a): the row's own reported factor
# ---------------------------------------------------------------------------

def test_reported_factor_wins_and_converts_an_unknown_unit():
    rows = [
        # A unit the library cannot resolve, but the survey weighed it.
        ("2019-20", "h1", "h1-1-1", "Maize", "sack", "dried", "A", 2.0, 100.0),
        # A unit the library CAN resolve; the survey's number still wins.
        # Not the KILOGRAM unit -- a Kg row reporting 3.0 is a mis-key and the
        # plausibility screen rejects it (see the screen tests below).
        ("2019-20", "h1", "h1-1-1", "Beans", POUND, "dried", "A", 5.0, 0.5),
        # No report -> the metric layer (KNOWN_UNIT is 'kg', which is READ).
        ("2019-20", "h2", "h2-1-1", "Maize", KNOWN_UNIT, "dried", "A", 7.0, np.nan),
    ]
    df = _frame(rows)
    f = harvest_kg_factors(df)
    assert list(f["KgFactorSource"]) == ["reported", "reported", "metric"]
    assert list(f["kg_per_unit"]) == [100.0, 0.5, 1.0]

    res = harvest_kg(df)
    assert res.loc[("2019-20", "h1", "h1-1-1", "Maize"), "Harvest_kg"] == 200.0
    assert res.loc[("2019-20", "h1", "h1-1-1", "Beans"), "Harvest_kg"] == 2.5
    assert res.loc[("2019-20", "h2", "h2-1-1", "Maize"), "Harvest_kg"] == 7.0


@pytest.mark.parametrize("bad", [0.0, -3.0, np.inf, -np.inf, np.nan])
def test_unusable_reported_factor_falls_through(bad):
    """0, negative and non-finite are DISCARDED, not clipped or used."""
    rows = [
        ("2019-20", "h1", "h1-1-1", "Maize", KNOWN_UNIT, "dried", "A", 4.0, bad),
        ("2019-20", "h2", "h2-1-1", "Beans", "sack", "dried", "A", 4.0, bad),
    ]
    f = harvest_kg_factors(_frame(rows))
    assert list(f["KgFactorSource"]) == ["metric", "none"]
    assert f["kg_per_unit"].iloc[0] == 1.0
    assert pd.isna(f["kg_per_unit"].iloc[1])
    assert f.attrs["kg_factor_sources"]["reported"] == 0


# ---------------------------------------------------------------------------
# Layer (b): the median of reported factors for the same (u, condition)
# ---------------------------------------------------------------------------

def _sack_group(n_reports, *, n_gaps=1, factor=100.0, condition="dried"):
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", "sack", condition, "A",
             1.0, factor) for k in range(n_reports)]
    rows += [("2019-20", f"g{k}", f"g{k}-1-1", "Maize", "sack", condition, "A",
              1.0, np.nan) for k in range(n_gaps)]
    return _frame(rows)


def test_survey_median_fills_a_gap_when_enough_rows_report():
    df = _sack_group(SURVEY_MEDIAN_MIN_REPORTS)
    f = harvest_kg_factors(df)
    assert f["KgFactorSource"].iloc[-1] == "survey_median"
    assert f["kg_per_unit"].iloc[-1] == 100.0
    assert set(f["KgFactorSource"].iloc[:-1]) == {"reported"}


@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize("min_reports", [1, 2])
def test_mali_2017_median_keeps_tree_and_seasonal_reports_separate(pooled, min_reports):
    """Both the condition-specific median and the unit-only fallback stay
    within the 7F/11F source class. Metric and other-country paths are intact.
    """
    rows = [
        ("2017-18", "season1", "a", "Crop", "sack", "dry", "A", 2.0, 100.0),
        ("2017-18", "season2", "a", "Crop", "sack", "fresh", "A", 2.0, 100.0),
        ("2017-18", "season3", "a", "Crop", "sack", "dry", "A", 2.0, np.nan),
        ("2017-18", "tree1", "Farm-level", "Mango", "sack", "dry", "A", 2.0, np.nan),
        ("2017-18", "tree2", "Farm-level", "Mango", "kg", "dry", "A", 2.0, np.nan),
        ("2017-18", "unclear", "a", "Crop", "sack", "dry", "A", 2.0, np.nan),
    ]
    mali = _frame(rows).assign(perennial=pd.array(
        [False, False, False, True, True, pd.NA], dtype="boolean"))
    other = mali.copy()
    if pooled:
        # Row-level country labels must win over a stale country attr.
        df = pd.concat({"Mali": mali, "Elsewhere": other}, names=["country"])
        df.attrs["country"] = "Elsewhere"
    else:
        df = mali
        df.attrs["country"] = "Mali"
    result = harvest_kg_factors(df, min_reports=min_reports)
    expected = ["reported", "reported", "survey_median", "none", "metric", "none"]
    assert result.KgFactorSource.iloc[:len(rows)].tolist() == expected
    np.testing.assert_equal(
        result.kg_per_unit.iloc[:len(rows)].to_numpy(),
        [100., 100., 100., np.nan, 1., np.nan])
    if pooled:
        assert result.KgFactorSource.iloc[len(rows):].tolist() == [
            "reported", "reported", "survey_median", "survey_median", "metric",
            "survey_median"]


def test_survey_median_does_not_fill_when_too_few_report():
    df = _sack_group(SURVEY_MEDIAN_MIN_REPORTS - 1)
    f = harvest_kg_factors(df)
    assert f["KgFactorSource"].iloc[-1] == "none"
    assert pd.isna(f["kg_per_unit"].iloc[-1])


def test_min_reports_kwarg_moves_the_bar():
    df = _sack_group(2)
    assert harvest_kg_factors(df)["KgFactorSource"].iloc[-1] == "none"
    lowered = harvest_kg_factors(df, min_reports=2)
    assert lowered["KgFactorSource"].iloc[-1] == "survey_median"
    # and it reaches harvest_kg, not just the companion
    assert harvest_kg(df, min_reports=2).shape[0] == 3


def test_survey_median_falls_back_from_condition_to_unit_alone():
    """A thin ``(u, condition)`` group defers to the same wave's ``u``."""
    conditions = ["dried", "fresh", "green", "dried_grain", "dry_at_harvest"]
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", "drum", cond, "A",
             1.0, 50.0) for k, cond in enumerate(conditions)]
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", "drum", "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    # (t, 'drum', 'dried') holds one report -- under the bar; (t, 'drum')
    # holds five -- at it.
    assert f["KgFactorSource"].iloc[-1] == "survey_median"
    assert f["kg_per_unit"].iloc[-1] == 50.0


@pytest.mark.parametrize("as_column", [False, True])
def test_unknown_condition_uses_and_contributes_to_the_unit_median(as_column):
    """GH #1968. Even a well-supported missing state has no fine median."""
    n = SURVEY_MEDIAN_MIN_REPORTS
    df = pd.concat([
        _sack_group(n, factor=3, condition="unknown_condition"),
        _sack_group(n, factor=15, condition="shell_not_applicable"),
    ])
    if as_column:
        df = df.reset_index("condition")
    # The first group's last row has a refused report. The second has a gap.
    df.iloc[n, df.columns.get_loc("KgFactor")] = 1000
    f = harvest_kg_factors(df)
    assert f.kg_reported_rejected.iloc[n]
    assert f.KgFactorSource.iloc[[n, -1]].tolist() == ["survey_median"] * 2
    assert f.kg_survey_median.tolist() == [9.] * (n + 1) + [15.] * (n + 1)
    assert f.kg_per_unit.tolist() == [3.] * n + [9.] + [15.] * (n + 1)

    # Both sets of donors are needed to clear this bar.
    pooled = harvest_kg_factors(df, min_reports=2 * n)
    assert pooled.kg_survey_median.eq(9.).all()
    too_thin = harvest_kg_factors(df, min_reports=2 * n + 1)
    assert too_thin.kg_survey_median.isna().all()


def test_survey_median_does_not_cross_a_wave():
    rows = [("2018-19", f"r{k}", f"r{k}-1-1", "Maize", "sack", "dried", "A",
             1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", "sack", "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    assert f["KgFactorSource"].iloc[-1] == "none"


def test_survey_median_ignores_unusable_reports():
    """A 0 report neither shifts the median nor counts toward N."""
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", "sack", "dried", "A",
             1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS - 1)]
    rows.append(("2019-20", "z", "z-1-1", "Maize", "sack", "dried", "A",
                 1.0, 0.0))
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", "sack", "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    assert f["KgFactorSource"].iloc[-1] == "none"


# ---------------------------------------------------------------------------
# The plausibility screen on the reported layer
# ---------------------------------------------------------------------------
#
# Uganda's first wired wave: 86 rows with a reported factor > 200 contributed
# 46.97M of a 57.9M kg national total.  The top ones are mis-keys -- a
# Sorghum row with quantity 147 and factor 147 000, a u='Kg' row claiming
# 260 000, and 2 017 / 2 018 from the adjacent year column.


def test_kilogram_unit_must_weigh_one():
    rows = [
        # a Kg row whose factor is not 1 -> rejected, falls to inferred (1.0)
        ("2019-20", "h1", "h1-1-1", "SimSim", KNOWN_UNIT, "dried", "A",
         2.0, 260_000.0),
        # 1% slack is allowed
        ("2019-20", "h2", "h2-1-1", "Maize", KNOWN_UNIT, "dried", "A",
         2.0, 1.005),
    ]
    f = harvest_kg_factors(_frame(rows))
    assert list(f["KgFactorSource"]) == ["metric", "reported"]
    assert list(f["kg_reported_rejected"]) == [True, False]
    assert f["kg_per_unit"].iloc[0] == 1.0          # NOT clipped, NOT rescaled
    assert f["kg_per_unit"].iloc[1] == 1.005


def test_factor_above_the_cap_is_rejected():
    rows = [
        ("2019-20", "h1", "h1-1-1", "Sorghum", "sack", "dried", "A",
         147.0, 147_000.0),
        ("2019-20", "h2", "h2-1-1", "Maize", "sack", "dried", "A",
         1.0, KG_FACTOR_MAX),          # exactly at the cap: kept
    ]
    f = harvest_kg_factors(_frame(rows))
    assert list(f["KgFactorSource"]) == ["none", "reported"]
    assert f.attrs["kg_factor_sources"]["reported_implausible"] == 1
    # the 147 000 row contributes NOTHING rather than 21.6 million kg
    assert len(harvest_kg(_frame(rows))) == 1


def test_calendar_year_on_a_non_kg_unit_is_rejected():
    rows = [
        ("2019-20", "h1", "h1-1-1", "Beans", "sack", "dried", "A", 1.0, 2_017.0),
        ("2019-20", "h2", "h2-1-1", "Soybean", "sack", "dried", "A", 1.0, 2_018.0),
    ]
    f = harvest_kg_factors(_frame(rows))
    assert list(f["kg_reported_rejected"]) == [True, True]
    assert set(f["KgFactorSource"]) == {"none"}


def test_a_rejected_report_does_not_enter_a_median():
    """Falls through 'exactly as if unreported' -- including out of the pool."""
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", "sack", "dried", "A",
             1.0, 147_000.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", "sack", "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    assert f["kg_survey_median"].isna().all()
    assert set(f["KgFactorSource"]) == {"none"}


def test_the_screen_count_rides_beside_a_partition_that_still_sums():
    rows = [
        ("2019-20", "h1", "h1-1-1", "Maize", "sack", "dried", "A", 1.0, 100.0),
        ("2019-20", "h2", "h2-1-1", "Maize", "sack", "dried", "A", 1.0, 9_999.0),
        ("2019-20", "h3", "h3-1-1", "Maize", KNOWN_UNIT, "dried", "A", 1.0, np.nan),
        ("2019-20", "h4", "h4-1-1", "Maize", "basket", "dried", "A", 1.0, np.nan),
    ]
    df = _frame(rows)
    counts = harvest_kg_factors(df).attrs["kg_factor_sources"]
    assert counts["reported_implausible"] == 1
    # the four SERVING layers still partition the frame ...
    assert sum(counts[layer] for layer in KG_FACTOR_LAYERS) == len(df)
    # ... and the rejected row is served by one of them, not lost
    # `survey_kg` and `survey_kg_zero`: GH #1436, 0 with no `Quantity_kg`.
    assert counts == {"survey_kg": 0, "survey_kg_zero": 0, "reported": 1, "shipped": 0, "survey_median": 0,
                      "metric": 1, "inferred": 0, "price_implied": 0, "none": 2,
                      "reported_implausible": 1,
                      "shipped_implausible": 0, "shipped_matched": 0,
                      "declared": 0}


def test_screen_is_inert_without_a_kgfactor_column():
    df = _frame(BASE_ROWS, with_kgfactor=False)
    f = harvest_kg_factors(df)
    assert f.attrs["kg_factor_sources"]["reported_implausible"] == 0
    assert not f["kg_reported_rejected"].any()
    assert_frame_equal(harvest_kg(df), _legacy_harvest_kg(df))


# ---------------------------------------------------------------------------
# The missing-unit sentinel is NOT a unit
# ---------------------------------------------------------------------------

def test_survey_median_refuses_the_missing_unit_sentinel():
    """``u='Unknown'`` means no unit was recorded, so there is no group.

    Reported rows still convert through layer (a) -- that is the whole point
    of ``KgFactor`` for Uganda's 2018-19 season A, which ships the factor and
    no unit code at all -- but their factors must not pool into a median, and
    the unreported rows must not receive one.  Otherwise the sentinel would
    manufacture weights out of containers of unrelated sizes.
    """
    reported = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", U_UNKNOWN, "dried",
                 "A", 2.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    gaps = [("2019-20", f"g{k}", f"g{k}-1-1", "Maize", U_UNKNOWN, "dried",
             "A", 2.0, np.nan) for k in range(2)]
    f = harvest_kg_factors(_frame(reported + gaps))

    n = SURVEY_MEDIAN_MIN_REPORTS
    assert list(f["KgFactorSource"]) == ["reported"] * n + ["none"] * 2
    # No survey_median value is computed for the sentinel AT ALL -- not on
    # the rows that reported, and not on the rows that did not.
    assert f["kg_survey_median"].isna().all()
    assert f.attrs["kg_factor_sources"]["survey_median"] == 0
    # ... and layer (a) still converts the rows that reported.
    assert (f["kg_per_unit"].iloc[:n] == 100.0).all()
    assert f["kg_per_unit"].iloc[n:].isna().all()


def test_sentinel_rows_do_not_feed_a_real_unit_group():
    """A sentinel row's report must not leak into another unit's median."""
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", U_UNKNOWN, "dried",
             "A", 1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", "sack", "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    assert f["KgFactorSource"].iloc[-1] == "none"


def test_nan_unit_is_treated_as_the_sentinel():
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", np.nan, "dried", "A",
             1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", np.nan, "dried", "A",
                 1.0, np.nan))
    f = harvest_kg_factors(_frame(rows))
    assert f["kg_survey_median"].isna().all()
    assert f["KgFactorSource"].iloc[-1] == "none"


def test_sentinel_rows_are_excluded_from_the_disagreement_audit():
    """A reported factor on a unit-less row has nothing to disagree with."""
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", U_UNKNOWN, "dried",
             "A", 1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    # one genuine unit, whose report is 100% off the inferred 1.0
    rows.append(("2019-20", "g0", "g0-1-1", "Maize", POUND, "dried", "A",
                 1.0, 1.0))
    d = harvest_kg_factors(_frame(rows)).attrs["kg_factor_disagreement"]
    assert d["reported_vs_survey_median"] == {"both": 0, "disagree": 0,
                                              "share": None}
    # only the real unit is in the denominator
    assert d["reported_vs_inferred"] == {"both": 1, "disagree": 1, "share": 1.0}


# ---------------------------------------------------------------------------
# Disclosure: the counts and the disagreement audit
# ---------------------------------------------------------------------------

def test_provenance_counts_sum_to_the_input_row_count():
    rows = [
        ("2019-20", "h1", "h1-1-1", "Maize", "sack", "dried", "A", 2.0, 100.0),
        ("2019-20", "h2", "h2-1-1", "Maize", KNOWN_UNIT, "dried", "A", 2.0, np.nan),
        ("2019-20", "h3", "h3-1-1", "Maize", "basket", "dried", "A", 2.0, np.nan),
        # Counted by the layer that gave it a FACTOR, even though a zero
        # Quantity keeps it out of the sum.
        ("2019-20", "h4", "h4-1-1", "Maize", "sack", "dried", "A", 0.0, 100.0),
    ]
    df = _frame(rows)
    counts = harvest_kg_factors(df).attrs["kg_factor_sources"]
    # The SERVING layers partition the frame; `reported_implausible` is a
    # screen count that rides alongside and is deliberately outside it, as is
    # `declared` (GH #931: rows the declared u_kg table offered a factor for)
    # and `survey_kg_zero` (GH #1436: a recorded 0 falls through).
    assert set(counts) == set(KG_FACTOR_LAYERS) | {"reported_implausible",
                                                   "shipped_implausible",
                                                   "shipped_matched",
                                                   "declared",
                                                   "survey_kg_zero"}
    assert sum(counts[layer] for layer in KG_FACTOR_LAYERS) == len(df)
    assert counts == {"survey_kg": 0, "reported": 2, "shipped": 0, "survey_median": 0,
                      "metric": 1, "inferred": 0, "price_implied": 0, "none": 1,
                      "reported_implausible": 0,
                      "shipped_implausible": 0, "shipped_matched": 0,
                      "declared": 0, "survey_kg_zero": 0}
    assert sum(counts[layer] for layer in KG_FACTOR_LAYERS) == len(df)
    # Two rows survive the sum: the zero-Quantity row drops despite being
    # counted `reported`, and the `none` row has no factor to apply.
    assert len(harvest_kg(df)) == 2


def test_harvest_kg_republishes_the_tallies_after_the_groupby():
    df = _frame(BASE_ROWS)
    res, f = harvest_kg(df), harvest_kg_factors(df)
    assert res.attrs["kg_factor_sources"] == f.attrs["kg_factor_sources"]
    assert res.attrs["kg_factor_disagreement"] == f.attrs["kg_factor_disagreement"]


def test_disagreement_reported_vs_inferred():
    """Both layers have a factor; how often do they differ by >10%?"""
    rows = [
        # ~3.5% off the inferred 0.4536 -> inside the band
        ("2019-20", "h1", "h1-1-1", "Maize", POUND, "dried", "A", 1.0, 0.47),
        # ~55% off -> outside it
        ("2019-20", "h2", "h2-1-1", "Maize", POUND, "dried", "A", 1.0, 1.0),
        # reported only: no inferred factor, so it is not in the denominator
        ("2019-20", "h3", "h3-1-1", "Maize", "sack", "dried", "A", 1.0, 9.0),
        # inferred only: likewise
        ("2019-20", "h4", "h4-1-1", "Maize", POUND, "dried", "A", 1.0, np.nan),
    ]
    d = harvest_kg_factors(_frame(rows)).attrs["kg_factor_disagreement"]
    assert d["tolerance"] == KG_FACTOR_DISAGREEMENT_TOLERANCE
    assert d["reported_vs_inferred"] == {"both": 2, "disagree": 1, "share": 0.5}


def test_disagreement_reported_vs_survey_median():
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", "sack", "dried", "A",
             1.0, 50.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    # one outlier report in the same group: median stays 50, this row is 150.
    # Both sit UNDER KG_FACTOR_MAX -- an outlier the screen would reject is a
    # different test (a rejected report never reaches the audit).
    rows.append(("2019-20", "z", "z-1-1", "Maize", "sack", "dried", "A",
                 1.0, 150.0))
    d = harvest_kg_factors(_frame(rows)).attrs["kg_factor_disagreement"]
    pair = d["reported_vs_survey_median"]
    assert pair["both"] == SURVEY_MEDIAN_MIN_REPORTS + 1
    assert pair["disagree"] == 1
    assert pair["share"] == pytest.approx(1 / (SURVEY_MEDIAN_MIN_REPORTS + 1))


def test_disagreement_is_empty_when_nothing_is_reported():
    d = harvest_kg_factors(_frame(BASE_ROWS, with_kgfactor=False)).attrs[
        "kg_factor_disagreement"]
    for pair in ("reported_vs_shipped", "reported_vs_survey_median",
                 "reported_vs_inferred"):
        assert d[pair] == {"both": 0, "disagree": 0, "share": None}


def test_companion_exposes_every_layer_for_auditing():
    """A maintainer must be able to see what each layer OFFERED, per unit."""
    rows = [("2019-20", f"r{k}", f"r{k}-1-1", "Maize", POUND, "dried",
             "A", 1.0, 2.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    f = harvest_kg_factors(_frame(rows))
    # `kg_survey` (GH #1436) joined what each layer offers.
    assert list(f.columns) == ["kg_per_unit", "KgFactorSource", "kg_survey",
                               "kg_survey_off_label", "kg_reported",
                               "kg_reported_rejected", "kg_shipped",
                               "kg_shipped_rejected", "kg_shipped_source",
                               "kg_metric", "kg_declared", "kg_survey_median",
                               "kg_inferred", "kg_label", "kg_label_ratio",
                               "kg_used_off_label",
                               # GH #2138: the refused candidates, shown not served
                               "kg_reported_refused",
                               "kg_reported_refused_reason",
                               "kg_shipped_refused",
                               "kg_shipped_refused_reason",
                               "kg_shipped_refused_source"]
    by_unit = f.groupby(f.index.get_level_values("u"))[
        ["kg_reported", "kg_inferred"]].median()
    assert by_unit.loc[POUND, "kg_reported"] == 2.0
    assert by_unit.loc[POUND, "kg_inferred"] == POUND_KG


def test_u_as_a_column_is_accepted():
    """Some countries carry ``u`` as a column, not an index level."""
    df = _frame(BASE_ROWS).reset_index("u")
    f = harvest_kg_factors(df)
    assert len(f) == len(df)
    assert f.index.equals(df.index)


# ---------------------------------------------------------------------------
# The canonical declaration
# ---------------------------------------------------------------------------

def test_kgfactor_is_declared_optional_in_the_canonical_schema():
    canonical = yaml.safe_load(_DATA_INFO.read_text(encoding="utf-8"))
    spec = canonical["Columns"]["crop_production"]["KgFactor"]
    assert spec["type"] == "float"
    assert spec["optional"] is True
    # Never required: no country must be forced to carry it, and the
    # null-read guard must not demand it (CLAUDE.md, "The Silent All-Null
    # Read" -- `optional:` columns are exempt at Site B).
    assert not spec.get("required", False)
    assert spec.get("note")


# ---------------------------------------------------------------------------
# Data-gated regression baseline
# ---------------------------------------------------------------------------

def _before_unhs_supplements(uganda, full):
    """Undo GH #2217 only on the AGSEC7 lines that carry the new codes."""
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root

    wave = "2005-06"
    walk = (uganda.updated_ids or {}).get(wave, {})
    keys = ["i", "season", "production_obs"]
    source = []
    for visit in "AB":
        path = countries_root() / "Uganda" / wave / "Data" / f"AGSEC7{visit}.dta"
        raw = get_dataframe(path, convert_categoricals=False)
        q = f"a7{visit.lower()}q"
        rows = raw.loc[raw[q+"1"].notna()]
        source.append(pd.DataFrame({
            "i": rows["HHID"].map(format_id).map(lambda i: walk.get(i, i)),
            "season": visit, "production_obs": "reported:" + rows[q+"1"].map(format_id),
            "crop": rows[q+"2b"], "u": rows[q+"3a"], "condition": rows[q+"3c"],
            "Condition_sold": rows[q+"4b"], "Quantity": rows[q+"3b"],
            "Quantity_sold": rows[q+"4a"], "Value_sold": rows[q+"5"],
            "KgFactor": rows[q+"3d"].where(rows[q+"3d"].gt(0)),
        }))
    native = pd.concat(source).set_index(keys)
    prior = full.reset_index()
    farm = prior.loc[prior["t"].eq(wave)]
    lines = pd.MultiIndex.from_frame(farm[keys])
    assert native.index.is_unique and lines.is_unique and lines.isin(native.index).all()
    native = native.loc[lines].set_axis(farm.index)
    for field in ("Quantity", "Quantity_sold", "Value_sold", "KgFactor"):
        assert same_numbers(farm[field], native[field])
    conditions = {10: "green", 15: "green_grain", 25: "fresh_grain",
                  30: "dry_at_harvest", 34: "dry_at_harvest_in_pods"}
    for field, labels, count, old in [
        ("condition", conditions, 64, "unknown_condition"),
        ("Condition_sold", conditions, 18, pd.NA),
        ("u", {74: "Gologolo (four to five litres)"}, 70, "Unknown"),
    ]:
        target = native[field].map(labels).dropna()
        assert len(target) == count
        assert farm.loc[target.index, field].eq(target).fillna(False).all()
        prior.loc[target.index, field] = old
    curry = native.loc[native["crop"].eq(850)]
    assert len(curry) == 1 and farm.loc[curry.index, "season"].eq("B").all()
    assert np.array_equal(farm["j"].eq("Curry"), native["crop"].eq(850))
    gained_kg = float((curry["Quantity"].astype(float) * curry["KgFactor"].astype(float)).sum())
    assert gained_kg > 0
    prior = prior.drop(curry.index).set_index(list(full.index.names))
    prior.attrs = full.attrs.copy()
    return prior, gained_kg


def _check_unhs_supplements(full, before, gained_kg):
    """Compare the incremental weight of the known container and new crop separately."""
    from lsms_library.transformations import sold_kg_factors

    assert len(full) == 156_352
    assert (full.index.get_level_values("plot_id") != "unknown_plot").sum() == 155_949
    unit = full.index.get_level_values("u") == "Gologolo (four to five litres)"
    assert unit.sum() == 70 and (full.index.get_level_values("t")[unit] == "2005-06").all()
    sources = harvest_kg_factors(full).loc[unit, "KgFactorSource"]
    assert sources.eq("reported").sum() == 67 and sources.eq("survey_median").sum() == 3
    assert _kg_factor_series(full.loc[unit]).isna().all()
    assert sold_kg_factors(full.loc[unit])["kg_per_sold_unit"].isna().all()
    after = harvest_kg(full)
    assert len(after) == 103_357 and after.index.is_unique
    assert (after.index.get_level_values("plot_id") == "Farm-level").sum() == 11_689
    assert after.attrs["unknown_plot_excluded"] == before.attrs["unknown_plot_excluded"]
    assert after.attrs["kg_factor_sources"] == {
        **before.attrs["kg_factor_sources"], "reported": 136_512,
        "survey_median": 5_507, "none": 5_870}
    change = after["Harvest_kg"].reindex(before.index) - before["Harvest_kg"]
    assert change.notna().all() and change.ge(0).all() and change.gt(0).sum() == 2
    assert change.sum() == pytest.approx(393.0, rel=1e-12)
    gained = after.loc[~after.index.isin(before.index)]
    assert len(gained) == 1 and gained.index.get_level_values("j")[0] == "Curry"
    assert gained["Harvest_kg"].sum() == pytest.approx(gained_kg, rel=1e-12)
    assert after["Harvest_kg"].sum() == pytest.approx(
        52_859_909.26843324 + 393.0 + gained_kg, rel=1e-9)


@pytest.mark.requires_s3
@names_no_household
def test_uganda_harvest_kg_baseline():
    """Pin Uganda's harvest_kg totals on the warm build.

    Re-measured 2026-09-09 after two deliberate moves: the 2018-19 ``KgFactor``
    wiring (#842/#849; the reported layer now serves 14,050 rows and the
    plausibility screen rejects 99) and the 2009-10 ``99999`` sentinel strip
    (#861; 3,077 sentinel-only rows leave, 133,683 -> 130,606).  The previous
    version of this test pinned the pre-wiring numbers and asked to be updated
    in the wiring PR; it was not, and failed on development for a day.  When a
    future change moves these numbers deliberately, update them here in the
    same PR rather than loosening the assertion.

    2026-09-09, the shipped-factor layer: the counts dict below gained
    ``shipped``, ``shipped_implausible`` and ``shipped_matched``, all 0,
    because ``shipped`` joined ``KG_FACTOR_LAYERS`` (whose counts partition
    the frame) and the two screen/join diagnostics ride beside it -- so every
    key is present on every call.  NO NUMBER MOVED; this call passes no
    ``shipped_factors`` table and Uganda has none to pass.

    2026-09-09, GH #850 defect (c) -- NUMBERS MOVED, deliberately, and only
    on the ``none`` -> ``inferred`` boundary.  Uganda's harvest units include
    ``Jerrican (5 lts)``, ``Cup/Mug(0.5lt)``, ``Sack (100 kgs)`` and the rest
    of that family: labels that STATE their kilograms in a spelling
    ``_parse_explicit_metric``'s word boundary forbade, so ``_kg_factor_series``
    returned NaN for them and 58,831 rows fell to the ``none`` layer.  Reading
    the label moves those rows to ``inferred`` (88,352 -> 29,521 none;
    28,147 -> 86,978 inferred), and ``harvest_rows`` 36,095 -> 78,532 with a
    total of 10.87e6 -> 28.68e6 kg.

    ``reported`` (14,050) and ``survey_median`` (57) do NOT move: they outrank
    ``inferred``, so a label the vocabulary newly reads changes nothing on a
    row whose own enumerator wrote a factor down.  That is also why the move
    is 58,831 rows and not the 62,321 that carry an affected label.

    A side effect worth naming rather than discovering later: the disagreement
    audit's ``reported_vs_inferred`` pair count goes 1,896 -> 5,370 and its
    disagreement share 5.4% -> 34.1%.  The newly-covered labels are VOLUME
    containers, and ``volume_as_mass=True`` reads a 5-litre jerrican as 5 kg
    where the enumerator recorded what the grain in it actually weighed.  The
    audit is doing its job; the gap is the specific-gravity assumption, not
    the vocabulary.
    """
    import lsms_library as ll

    uganda = ll.Country("Uganda")
    full = uganda.crop_production()
    # GH #2217. Check today's totals and keep every earlier pin on the
    # projection reconstructed from the 2005-06 questionnaire codes.
    cp, gained_kg = _before_unhs_supplements(uganda, full)
    assert "KgFactor" in cp.columns
    res = harvest_kg(cp)
    _check_unhs_supplements(full, res, gained_kg)
    # GH849, 2026-10-22: twelve reported-factor mappings at GH1198's native
    # observation grain. The held-source row/slot and direct product/median
    # oracles preserve every other payload and the existing screens.
    # #1358 (GH #1120 D3): 403 rows whose source plot is missing (360 2009-10,
    # 43 2011-12) are served under `unknown_plot`.  Everything on a known plot
    # stays what it was; these are the pins to trust.
    # GH #2152 (U13, 2026-12-20), cold against cdae467f6: 2005-06's AGSEC7A/7B
    # harvests join as 22,187 `Farm-level` rows (10,714 A / 11,473 B); harvest_kg
    # gains 11,689 household-crop rows and 7,126,356.675454274 kg, and no other
    # wave moves (134,164 -> 156,351; 133,761 -> 155,948; 88,980 -> 100,669).
    # Ruling 2026-12-21 (PR #2206 review, finding 3; GH #2216): 2005-06's Q3d is
    # kept off the ladder (in its own column, since removed) until #2216's stated-mass
    # rule lands.  Cold against 3d4b6f0eb (step ug16-f23): the same 156,351
    # rows; 2005-06 harvest_kg 11,689 rows / 7,126,356.675454274 kg ->
    # 8,945 / 3,894,610.460127214 (its 22,187 rows: reported 20,162,
    # survey_median 571, none 1,454 -> metric 14,266, none 7,921); every other
    # wave's harvest_kg is frame-equal.
    # GH #2216 / #2129 (2026-12-24, cold against 6f641566f): 2005-06's Q3d and
    # 2009-10's Q6d are `KgFactor`, and a report more than 10x from its label's
    # stated mass is refused, except a report of exactly 1 below it.  Rows
    # 97,925 -> 103,386 (2005-06 8,945 -> 11,689, 2009-10 11,589 -> 14,306);
    # kilograms per wave in `Uganda/_/CONTENTS.org`.
    assert len(cp) == 156_351
    assert (cp.index.get_level_values("plot_id") != "unknown_plot").sum() == 155_948
    # GH #1460, ruled @ligon 2026-11-04: `harvest_kg` excludes `unknown_plot` and
    # reports it, per the consumer rule in lsms_library/data_info.yml.
    # Issue 2457 (maintainer, 2026-12-24): `Others specify` takes no averaged weight.
    # 741 rows leave survey_median for none (41 with a quantity, 28,957.75 kg), so 30
    # harvests leave (was 103,386).  No other row moves.
    assert len(res) == 103_356
    # GH #1968, cold against 41b106c9f. Only 2010-11 gains kilograms.
    # Of 705 gaps, 696 carry zero quantity and nine contribute 251 units.
    unit = ((cp.index.get_level_values("t") == "2010-11")
            & (cp.index.get_level_values("u") == "Others specify"))
    cell = unit & (cp.index.get_level_values("condition") == "unknown_condition")
    f = harvest_kg_factors(cp)
    fine = f.loc[cell, "kg_reported"].dropna()
    coarse = f.loc[unit, "kg_reported"].dropna()
    assert (len(fine), fine.median()) == (8, 8)
    assert (len(coarse), coarse.median()) == (59, 20)
    # Issue 2457: these 705 rows were served that 20 kg median; now they have no weight.
    assert not (unit & f.KgFactorSource.eq("survey_median")).any()
    served = cell & f.KgFactorSource.eq("none")
    quantity = cp.loc[served, "Quantity"]
    assert (len(quantity), quantity.eq(0).sum(), quantity.sum()) == (705, 696, 251)
    assert f.loc[served, "kg_per_unit"].isna().all()
    # 42,026,694.99297963 + 251 * (20 - 8), + 3,894,610.460127214 for 2005-06
    # (#2152; 7,126,356.675454274 while Q3d was `KgFactor`, ruling 2026-12-21):
    # 45,924,317.45310685 until GH #2216 / #2129.
    # 52,888,867.01843408 until issue 2457.
    assert res["Harvest_kg"].sum() == pytest.approx(52_859_909.26843324, rel=1e-9)
    farm = res.index.get_level_values("plot_id") == "Farm-level"
    assert (farm.sum(), (res.index.get_level_values("t")[farm] == "2005-06").all()) == (11_688, True)
    assert res.attrs["unknown_plot_excluded"] == {
        "rows": 403, "rows_with_kg": 379, "kg": pytest.approx(118_788.8999866858)}
    # `survey_kg` and `survey_kg_zero` (GH #1436) are 0: Uganda has no `Quantity_kg`.
    # GH #1559 (2026-12-21): `price_implied` joins at 0, off by default; no number moves.
    # GH #2152: the 22,187 2005-06 rows added reported 20,162, survey_median 571,
    # none 1,454 and reported_implausible 83 (was 96,777 / 4,841 / 8,867 / 439).
    # Ruling 2026-12-21 (GH #2216): with Q3d raw they add metric 14,266 and
    # none 7,921 instead, and nothing else (was 116,939 / 5,412 / 23,679 /
    # 10,321 / 522 with Q3d as `KgFactor`).
    # GH #2216 / #2129: both waves' reports on the ladder, 121 refused as
    # `off_label` (was 96,777 / 4,841 / 37,945 / 16,788 / 439).
    # Issue 2457: survey_median 6,245 -> 5,504 and none 5,132 -> 5,873.
    assert res.attrs["kg_factor_sources"] == {
        "survey_kg": 0, "reported": 136_511, "shipped": 0, "survey_median": 5_504,
        "metric": 8_463, "inferred": 0, "price_implied": 0, "none": 5_873,
        "reported_implausible": 784, "shipped_implausible": 0,
        "shipped_matched": 0, "declared": 0, "survey_kg_zero": 0}
    # GH #931 (2026-10-19): `declared` joins the dict and NO NUMBER MOVES.
    # Uganda's own `u` table maps nothing to a unit the merged `u_kg` declares
    # (only `Quintal`, globally), so the crop ladder now READS the declaration
    # and finds nothing in it for this country -- measured 0 of 133,331 rows
    # whose kg_per_unit differs, before vs after.
    assert res.attrs["kg_factor_declared_from"] == "attrs"
    # GH #929: all 86,978 moved from `inferred` to `metric` and NOTHING else
    # changed -- same Harvest_kg sum, same row counts.  Uganda's crop factors,
    # like Ethiopia's, are entirely READ; the price-ratio inference serves this
    # country nothing.
    #
    # GH #848 (2026-09-24): the second harvest-CONDITION slot of 2018-19
    # AGSEC5B and 2019-20 agsec5b is now read, and the numbers MOVED,
    # deliberately.  Cold private-root build, before -> after:
    #   rows              130,606 -> 133,331  (+1,422 2018-19 B = 1,436 slot-2
    #                     records - 14 that share (plot, crop, u, condition)
    #                     with slot 1 and are summed; +1,303 2019-20 B =
    #                     1,307 - 4)
    #   harvest_kg rows    78,532 ->  78,571  (plot-crop grain; slot 2 mostly
    #                     adds a condition to a plot-crop already present)
    #   Harvest_kg sum     28,680,848.595 -> 29,093,322.408 kg  (+412,473.8;
    #                     2018-19 5,904,803 -> 6,152,896, 2019-20 3,668,441
    #                     -> 3,832,822)
    #   reported           14,050 -> 14,972  (s5bq06d_2, 934 positive factors,
    #                     minus the 9 collisions where slot 1's factor is
    #                     kept by first(); 2019-20 wires NO kg_factor, #849)
    #   reported_implausible   99 -> 102     survey_median 57 -> 555
    #   metric         86,978 -> 88,190      none 29,521 -> 29,614


# ---------------------------------------------------------------------------
# GH #931: the crop ladder READS a country's declared `u_kg` table
# ---------------------------------------------------------------------------
#
# Ruling (@ligon, 2026-10-18): "harvest_kg_factors reads the declared u_kg
# (where a country ships a conversion table, use it)."  Until then this section
# pinned the opposite -- the crop ladder was blind to `u_kg` -- because
# Ethiopia's external check on the WB shipped table was phrased as "rows the
# library has no opinion on" and a declared quintal would have made it compare
# the WB table with the library's own `u_kg`.  That check is re-expressed in
# the same change against a cited answer key
# (`test_ethiopia_shipped_factors.py::test_shipped_quintal_matches_the_external_answer_key`).
#
# `quintal` is the unit throughout because GH #919 keeps it out of
# KNOWN_METRIC and out of the explicit-metric parser, so a declaration is the
# ONLY way it can resolve: any `metric` value below came from the declaration.

QUINTAL_ROWS = [
    ("2019-20", "h1", "h1-1-1", "Teff", "quintal", "dried", "A", 3.0, np.nan),
    ("2019-20", "h1", "h1-1-1", "Maize", KNOWN_UNIT, "dried", "A", 40.0, np.nan),
]


def _quintal_source(f):
    q = f.xs("quintal", level="u")
    return q["KgFactorSource"].tolist(), q["kg_per_unit"].tolist()


def test_crop_ladder_reads_a_declared_unit_kg():
    """Handed a declaration, the quintal is served at it, on `metric`."""
    import inspect
    from lsms_library.transformations import _seeded_kg_factors

    for fn in (harvest_kg_factors, harvest_kg):
        assert inspect.signature(fn).parameters["unit_kg"].default is None

    df = _frame(QUINTAL_ROWS, with_kgfactor=False)
    assert "quintal" not in _seeded_kg_factors(df)        # not a seed

    f = harvest_kg_factors(df, unit_kg={"Quintal": 100.0})  # case-insensitive
    assert _quintal_source(f) == (["metric"], [100.0])
    assert f["kg_declared"].iloc[0] == 100.0
    assert np.isnan(f["kg_declared"].iloc[1])     # `kg` is a seed, not declared
    assert f.attrs["kg_factor_sources"]["metric"] == 2
    assert f.attrs["kg_factor_sources"]["none"] == 0
    assert f.attrs["kg_factor_sources"]["declared"] == 1
    assert f.attrs["kg_factor_declared_from"] == "argument"
    res = harvest_kg(df, unit_kg={"quintal": 100.0})
    assert res["Harvest_kg"].sum() == pytest.approx(3 * 100.0 + 40.0)


def test_a_frame_with_no_declaration_is_served_none_and_says_why():
    """No record, no argument: the quintal is `none`, and the attrs say it
    was for want of a TABLE (`declared_from` None), not of a declared unit."""
    f = harvest_kg_factors(_frame(QUINTAL_ROWS, with_kgfactor=False))
    assert _quintal_source(f)[0] == ["none"]
    assert f.attrs["kg_factor_sources"]["declared"] == 0
    assert f.attrs["kg_factor_declared_from"] is None


def test_the_declaration_is_read_from_attrs_by_default():
    """The shape `Country._finalize_result` stamps on `crop_production`."""
    from lsms_library.transformations import UNIT_KG_ATTRS_KEY

    df = _frame(QUINTAL_ROWS, with_kgfactor=False)
    df.attrs[UNIT_KG_ATTRS_KEY] = {"Someland": {"quintal": 100.0}}
    df.attrs["country"] = "Someland"
    f = harvest_kg_factors(df)
    assert _quintal_source(f) == (["metric"], [100.0])
    assert f.attrs["kg_factor_declared_from"] == "attrs"
    # `harvest_kg` copies the frame; the record must survive the copy.
    assert harvest_kg(df)["Harvest_kg"].sum() == pytest.approx(340.0)


def test_an_explicit_argument_beats_the_record_and_empty_declares_nothing():
    """`unit_kg={}` is "declare nothing", NOT "fall back to attrs" -- tested
    with `is None`, never by truthiness."""
    from lsms_library.transformations import UNIT_KG_ATTRS_KEY

    df = _frame(QUINTAL_ROWS, with_kgfactor=False)
    df.attrs[UNIT_KG_ATTRS_KEY] = {"Someland": {"quintal": 100.0}}
    assert _quintal_source(harvest_kg_factors(df, unit_kg={"quintal": 45.36})
                           ) == (["metric"], [45.36])
    off = harvest_kg_factors(df, unit_kg={})
    assert _quintal_source(off)[0] == ["none"]
    assert off.attrs["kg_factor_declared_from"] == "argument"


def test_a_declaration_outranks_known_metric_as_on_the_food_ladder():
    """GH #919: the declared layer is the only one a country can override, so
    it beats KNOWN_METRIC (`pound` 0.453592) -- here a hypothetical regional
    pound -- exactly as `_seeded_kg_factors(unit_kg=...)` does for food."""
    rows = [("2019-20", "h1", "h1-1-1", "Maize", POUND, "dried", "A", 2.0,
             np.nan)]
    f = harvest_kg_factors(_frame(rows, with_kgfactor=False),
                           unit_kg={"pound": 0.46})
    assert f["kg_per_unit"].tolist() == [0.46]
    assert f["kg_metric"].tolist() == [0.46]
    assert f["kg_inferred"].tolist() == [0.46]
    assert f["KgFactorSource"].tolist() == ["metric"]


def test_crop_declared_overlay_equals_food_seeding():
    """The crop ladder lays the declaration over the seeds PER ROW (a pooled
    `Feature` frame needs one table per country); the food ladder threads it
    into `_seeded_kg_factors`.  Same declaration, same frame -> the same
    number for every row, including a declared override of KNOWN_METRIC, a
    label the parser reads, and a unit nobody knows."""
    from lsms_library.transformations import _seeded_kg_factors

    rows = [
        ("2019-20", "h1", "h1-1-1", "Teff", "Quintal", "dried", "A", 1.0, np.nan),
        ("2019-20", "h2", "h2-1-1", "Maize", KNOWN_UNIT, "dried", "A", 1.0, np.nan),
        ("2019-20", "h3", "h3-1-1", "Maize", "Sack (50 kgs)", "dried", "A", 1.0, np.nan),
        ("2019-20", "h4", "h4-1-1", "Maize", POUND, "dried", "A", 1.0, np.nan),
        ("2019-20", "h5", "h5-1-1", "Maize", "basket", "dried", "A", 1.0, np.nan),
        ("2019-20", "h6", "h6-1-1", "Maize", "Sack (50 kgs)", "dried", "A", 1.0, np.nan),
    ]
    df = _frame(rows, with_kgfactor=False)
    declared = {"quintal": 100.0, "pound": 0.46, "sack (50 kgs)": 49.0}
    seeds = _seeded_kg_factors(df, unit_kg=declared)
    units = df.index.get_level_values("u").astype(str).str.lower()
    want = np.array([seeds.get(u, np.nan) for u in units], dtype=float)
    got = harvest_kg_factors(df, unit_kg=declared)["kg_per_unit"].to_numpy()
    np.testing.assert_array_equal(got, want)
    assert np.isnan(got[4])                      # 'basket': nobody knows


def test_a_declaration_never_reaches_a_row_with_no_unit():
    """U_UNKNOWN is the absence of a unit (GH #1041 ruling); a table keyed on
    units has nothing to say about it, even if someone declares the spelling."""
    rows = [("2019-20", "h1", "h1-1-1", "Maize", U_UNKNOWN, "dried", "A", 2.0,
             np.nan)]
    f = harvest_kg_factors(_frame(rows, with_kgfactor=False),
                           unit_kg={U_UNKNOWN: 50.0})
    assert f["KgFactorSource"].tolist() == ["none"]
    assert np.isnan(f["kg_declared"]).all()
    assert f.attrs["kg_factor_sources"]["declared"] == 0


def test_a_declaration_ranks_below_the_rows_own_reported_factor():
    """`metric` sits where it always has: the enumerator's number wins, and
    the declaration is still visible for the audit."""
    rows = [("2019-20", "h1", "h1-1-1", "Teff", "quintal", "dried", "A", 1.0,
             80.0)]
    f = harvest_kg_factors(_frame(rows), unit_kg={"quintal": 100.0})
    assert f["KgFactorSource"].tolist() == ["reported"]
    assert f["kg_per_unit"].tolist() == [80.0]
    assert f["kg_declared"].tolist() == [100.0]
    assert f.attrs["kg_factor_sources"]["declared"] == 1


def test_a_multi_country_record_with_no_country_axis_is_refused_loudly():
    """Guessing would hand one country's quintal to another (100 kg vs 100 lb,
    GH #919).  With no `country` level and no `attrs['country']` among the
    record's keys, NOTHING is applied and a warning says so; with one, that
    country's table is used."""
    from lsms_library.transformations import UNIT_KG_ATTRS_KEY

    df = _frame(QUINTAL_ROWS, with_kgfactor=False)
    df.attrs[UNIT_KG_ATTRS_KEY] = {"Ethiopia": {"quintal": 100.0},
                                   "Guatemala": {"quintal": 45.36}}
    with pytest.warns(UserWarning, match="no 'country' level"):
        f = harvest_kg_factors(df)
    assert _quintal_source(f)[0] == ["none"]

    df.attrs["country"] = "Guatemala"
    assert _quintal_source(harvest_kg_factors(df)) == (["metric"], [45.36])


def test_a_country_level_serves_each_row_its_own_table():
    """The `Feature` shape: a `country` level and a record keyed by it."""
    from lsms_library.transformations import UNIT_KG_ATTRS_KEY

    rows = [("2019-20", "h1", "h1-1-1", "Teff", "quintal", "dried", "A", 1.0,
             np.nan)] * 2
    df = _frame(rows, with_kgfactor=False)
    df = pd.concat({"Ethiopia": df.iloc[[0]], "Guatemala": df.iloc[[1]],
                    "Malawi": df.iloc[[0]]}, names=["country"])
    df.attrs[UNIT_KG_ATTRS_KEY] = {"Ethiopia": {"quintal": 100.0},
                                   "Guatemala": {"quintal": 45.36}}
    f = harvest_kg_factors(df)
    got = dict(zip(f.index.get_level_values("country"), f["kg_per_unit"]))
    assert got["Ethiopia"] == 100.0 and got["Guatemala"] == 45.36
    assert np.isnan(got["Malawi"])          # declares nothing -> nothing
    assert f.attrs["kg_factor_sources"]["declared"] == 2
