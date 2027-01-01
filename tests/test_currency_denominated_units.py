"""GH #770: currency-denominated ``u`` labels get no inferred kg factor.

``conversion_to_kgs`` infers a kg-per-unit factor for *every* non-metric
label that carries an Expenditure.  ``u='Value'`` used to get one for
exactly the same reason ``Heap`` / ``Bowl`` / ``Piece`` do -- GhanaLSS got
``value -> 0.49139``, Panama ``value -> 0.34892``.  ``_apply_kg_conversion``
then multiplied the cedi/balboa amount by it and relabelled the row
``u='kg'``, so ``food_quantities(units='kgs')`` served **currency as mass**
and ``food_prices(units='kgvalue')`` returned the CONSTANT ``1/0.49139 =
2.035038`` for every item in six of GhanaLSS's seven waves.

The diagnosis is *not* "Value is non-physical".  Value = Quantity x Price,
so ``Value / Price = Quantity``: prices are the units in which value
measures quantity, and the kg factor for ``Value`` exists and equals
``1/price``.  The defect is one of GRANULARITY -- ``conversion_to_kgs``
returns one factor per unit LABEL, while ``1/price`` varies over
``(j, t, m)``.  NaN is the honest interim state; recovering the factor from
a price source is separate work (Step 2 of #770).

What follows is the data-free half.  The data-gated half (measured row
counts on GhanaLSS and Panama) is at the bottom, skipped where the
microdata is unavailable.

Note on the two tests that look like they already cover this:
``test_food_prices_units_kwarg.py::test_food_prices_kgvalue_drops_lcu_rows``
and ``::test_food_quantities_kgs_carries_lcu_rows`` assert the intended
POST-fix behaviour and passed BEFORE the fix -- their fixture's lone
``u='Value'`` row sits in a household with no kg anchor, so no factor could
be inferred for it in that frame.  They look like protection and were not;
the positive control below is what stops this exclusion quietly widening.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    KNOWN_METRIC,
    _CURRENCY_DENOMINATED_UNITS,
    _apply_kg_conversion,
    _get_kg_factors,
    conversion_to_kgs,
    food_prices_from_acquired,
    food_quantities_from_acquired,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def inference_frame():
    """A frame in which inference DOES fire, for both kinds of label.

    Shaped like the reproduction in GH #770 (legacy ``(t, m, i, u)`` index,
    ``i`` the item).  Per market: a ``kg`` anchor at 5/kg, a ``Heap`` at 15
    per heap (so 3 kg/heap is inferable), and currency rows in two casings.

    Before the fix ``conversion_to_kgs`` returned a ``Value`` key here; the
    inferred number did not depend on ``Quantity`` at all (verified in the
    plan by scaling the ``Value`` rows' Quantity 1x / 3x / 100x -- the factor
    did not move), which is why a "Quantity == Expenditure" detector would
    have been testing the symptom rather than the cause.
    """
    rows = []
    for m in ('A', 'B'):
        for k in range(6):
            rows.append(('2020', m, 'maize', 'kg', 2.0, 10.0))
            rows.append(('2020', m, 'maize', 'Heap', 1.0, 15.0))
            rows.append(('2020', m, 'maize', 'Value', 7.0 + k, 7.0 + k))
            rows.append(('2020', m, 'maize', 'VALUE', 3.0 + k, 3.0 + k))
    return pd.DataFrame(
        rows, columns=['t', 'm', 'i', 'u', 'Quantity', 'Expenditure'],
    ).set_index(['t', 'm', 'i', 'u'])


@pytest.fixture
def canonical_frame():
    """Canonical ``(t, v, i, j, u, s)`` food_acquired with a kg anchor.

    Unlike the fixture in ``test_food_prices_units_kwarg.py``, the ``Value``
    rows here share a household/item cell WITH kg rows, so the pre-fix
    inference had everything it needed to fabricate a factor for them.
    """
    tuples, qty, exp = [], [], []
    for k in range(6):
        tuples.append(('2020', 'C1', 'H1', 'maize', 'kg', 'purchased'))
        qty.append(2.0)
        exp.append(10.0)
        tuples.append(('2020', 'C1', 'H1', 'maize', 'Heap', 'purchased'))
        qty.append(1.0)
        exp.append(15.0)
        tuples.append(('2020', 'C1', 'H1', 'maize', 'Value', 'purchased'))
        qty.append(7.0 + k)
        exp.append(7.0 + k)
    idx = pd.MultiIndex.from_tuples(
        tuples, names=['t', 'v', 'i', 'j', 'u', 's'])
    return pd.DataFrame({'Quantity': qty, 'Expenditure': exp}, index=idx)


# ---------------------------------------------------------------------------
# The registry, and its link to country._RESERVED_U_SENTINELS
# ---------------------------------------------------------------------------

def test_registry_is_lowercase_and_regex_free():
    """Lower-cased keys (the lookup lower-cases), and no compiled regex.

    A compiled-regex module constant would land in the hashed import closure
    and is un-serialisable there -- GH #780.
    """
    assert _CURRENCY_DENOMINATED_UNITS == {'value'}
    for u in _CURRENCY_DENOMINATED_UNITS:
        assert isinstance(u, str) and u == u.lower()


# ---------------------------------------------------------------------------
# conversion_to_kgs / _get_kg_factors
# ---------------------------------------------------------------------------

def test_conversion_to_kgs_emits_no_currency_key(inference_frame):
    got = conversion_to_kgs(inference_frame)
    lowered = {str(k).lower() for k in got}
    assert not (lowered & _CURRENCY_DENOMINATED_UNITS), got


def test_conversion_to_kgs_positive_control(inference_frame):
    """A genuinely PHYSICAL non-metric label in the SAME frame still gets one.

    Without this the exclusion could widen to every inferred unit and every
    other assertion in this file would still pass.  ``Heap`` is the right
    control and ``kg`` is not: ``kg`` is in ``KNOWN_METRIC`` and never
    depends on the inference at all.
    """
    assert 'heap' not in KNOWN_METRIC          # so it MUST come from inference
    got = {str(k).lower(): v for k, v in conversion_to_kgs(inference_frame).items()}
    assert 'heap' in got, got
    # 15 per heap against 5 per kg -> 3 kg per heap.
    assert got['heap'] == pytest.approx(3.0)


def test_currency_labels_excluded_case_insensitively(inference_frame):
    """'Value' and 'VALUE' are both gone; the physical control survives both."""
    got = {str(k).lower() for k in conversion_to_kgs(inference_frame)}
    assert 'value' not in got
    assert 'heap' in got


def test_get_kg_factors_emits_no_currency_key(inference_frame):
    factors = _get_kg_factors(inference_frame)
    assert not (set(factors) & _CURRENCY_DENOMINATED_UNITS), factors
    assert factors['heap'] == pytest.approx(3.0)     # positive control again
    assert factors['kg'] == 1                        # KNOWN_METRIC untouched


# DELETED: ``test_all_currency_frame_infers_nothing_without_raising``.
#
# Its docstring claimed to test "the edge case this change CREATES: filtering
# can empty the frame".  It did not.  Measured by mutation in the adversarial
# review of PR #784: the test PASSES with the behaviour reverted, because a
# pre-fix all-currency frame is not emptied either -- it produces all-NaN and
# ``kgper.dropna()`` returns ``{}`` regardless.  It could not distinguish the
# two worlds it named, which is precisely the "looked like protection and was
# not" failure this PR's own body warns about; leaving a third such test after
# calling out two would be worse than having none.
#
# The empty-frame path is exercised for real by the data-gated
# ``test_ghanalss_food_prices_rows_and_waves`` below: GhanaLSS 1987-88 and
# 1988-89 are 100% ``u='Value'``, and the assertion that only ``2016-17``
# survives is only reachable if those waves empty without raising.


def test_currency_rows_cannot_move_other_units_factors(inference_frame):
    """Dropping the currency rows changes nothing else.

    The corpus-level form of this assertion is "the factor map loses exactly
    the ``value`` key"; this is its data-free twin.  It is the reason the
    filter sits before the ``pkg`` baseline rather than only in the
    ``v_infer`` step -- a currency row with a non-null ``Quantity_kg`` would
    otherwise enter ``pkg`` via the ``.where(..., Quantity_kg)`` fill.
    """
    u = inference_frame.index.get_level_values('u').astype(str).str.lower()
    without = inference_frame[~u.isin(_CURRENCY_DENOMINATED_UNITS)]
    assert _get_kg_factors(inference_frame) == _get_kg_factors(without)


# ---------------------------------------------------------------------------
# _apply_kg_conversion and the derived tables
# ---------------------------------------------------------------------------

def test_apply_kg_conversion_leaves_quantity_kg_nan(inference_frame):
    v = _apply_kg_conversion(inference_frame, _get_kg_factors(inference_frame))
    u = v.index.get_level_values('u').astype(str).str.lower()
    is_currency = u.isin(_CURRENCY_DENOMINATED_UNITS)
    assert v.loc[np.asarray(is_currency), 'Quantity_kg'].isna().all()
    # positive control: the physical non-metric label IS converted
    assert v.loc[np.asarray(u == 'heap'), 'Quantity_kg'].notna().all()


def test_food_quantities_kgs_carries_currency_rows_natively(canonical_frame):
    """Carry rule (the docstring's own promise) now actually holds."""
    out = food_quantities_from_acquired(canonical_frame, units='kgs')
    u = out.index.get_level_values('u').astype(str)
    assert (u == 'Value').any()
    # 6 rows, Quantity 7..12, summed to one (t, i, j, u, s) cell
    val = out[u == 'Value']['Quantity'].sum()
    assert val == pytest.approx(sum(7.0 + k for k in range(6)))
    # and the physical control IS relabelled kg
    assert (u == 'kg').any()


def test_food_prices_kgvalue_drops_currency_rows(canonical_frame):
    """``kgvalue`` has no defined answer for a currency row, so it drops it.

    ``food_prices_from_acquired`` ends in ``_drop_unpriceable``; the row does
    not come back as NaN, it ceases to exist.  Before the fix these rows
    survived carrying the constant ``1 / inferred_factor``.
    """
    out = food_prices_from_acquired(canonical_frame, units='kgvalue')
    u = out.index.get_level_values('u').astype(str)
    assert not (u == 'Value').any()
    # Positive control, and the sharper half of it: the inferred factor
    # yields a PHYSICALLY SENSIBLE price.  Heap costs 15 for 3 kg, the kg
    # anchor 10 for 2 kg -- both 5 per kg, which is exactly the premise the
    # inference rests on.  ``Value`` produced a constant instead, and that
    # is the difference this whole change is about.
    assert out.loc[u == 'Heap', 'Price'].unique() == pytest.approx([5.0])
    assert out.loc[u == 'kg', 'Price'].unique() == pytest.approx([5.0])


def test_food_prices_unitvalue_drops_the_currency_tautology(canonical_frame):
    """``unitvalue`` never used a kg factor, but its ``Value`` rows were the
    constant 1.0 -- cedi per cedi.  Moved by GH #1129 (ruling @ligon
    2026-11-12): they are dropped and counted in the ``currency`` bucket."""
    out = food_prices_from_acquired(canonical_frame, units='unitvalue')
    u = out.index.get_level_values('u').astype(str)
    assert not (u == 'Value').any()
    assert out.attrs['price_rows_dropped']['currency'] > 0
    assert (u == 'Heap').any()                 # the physical units stay


def _unpriceable_frame(labels):
    """(t, i, j, u, s) frame with an all-NaN Price, one row per ``u`` label."""
    idx = pd.MultiIndex.from_tuples(
        [('2020', 'H1', 'maize', u, 'purchased') for u in labels],
        names=['t', 'i', 'j', 'u', 's'])
    return pd.DataFrame({'Price': [np.nan] * len(labels)}, index=idx)


def test_drop_unpriceable_is_silent_when_the_whole_loss_is_by_design():
    """An all-currency loss must NOT fire the threshold (GH #770 review).

    This is the concentration defect the review measured on GhanaLSS
    ``kgvalue``: 3,492,915 of 3,493,339 lost rows were by-design currency
    and 424 were everything else, so the warning read 79.84% forever and
    could no longer report a NEW defect in its own cell.  With currency in
    its own bucket the residual loss here is 0 of 0 and nothing is emitted
    -- but the rows are still COUNTED, so the drop is not invisible.
    """
    from lsms_library.transformations import (
        UnpriceableRowsWarning, _drop_unpriceable,
    )
    v = _unpriceable_frame(['Value'] * 4)
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter('always')
        out = _drop_unpriceable(v, 'kgvalue', np.array([True] * 4))
    assert not [w for w in rec
                if issubclass(w.category, UnpriceableRowsWarning)]
    tally = out.attrs['price_rows_dropped']
    assert tally['currency'] == 4          # counted, not hidden
    assert tally['expected'] == 0          # excluded from the denominator
    assert tally['expected_gross'] == 4    # ... and the raw figure kept
    assert tally['dropped_expected'] == 0
    assert tally['lost_fraction'] == 0.0


def test_drop_unpriceable_reports_the_residual_loss_beside_the_bucket():
    """A REAL loss still fires, and the message separates the two causes.

    The discriminating case: 1 genuinely-broken row among 4 currency rows.
    Pre-bucket this was 5/5 = 100% with one undifferentiated explanation;
    post-bucket it is 1/1 with the 4 named separately as by-design.
    """
    from lsms_library.transformations import (
        UnpriceableRowsWarning, _drop_unpriceable,
    )
    v = _unpriceable_frame(['Value'] * 4 + ['Heap'])
    with pytest.warns(UnpriceableRowsWarning) as rec:
        _drop_unpriceable(v, 'kgvalue', np.array([True] * 5))
    msg = str(rec[0].message)
    assert 'dropped 1 of 1' in msg          # the residual, not 5 of 5
    assert 'A further 4 row(s)' in msg      # the bucket, reported
    assert 'CURRENCY-DENOMINATED' in msg
    assert '#770' in msg
    # the inf explanation must stay, scoped to inf
    assert '0-as-missing' in msg


def test_drop_unpriceable_omits_the_currency_sentence_when_none_present():
    """NIT 3: don't explain u='Value' on a drop that is entirely about litres.

    Observed in ``test_volume_as_mass_kwarg.py`` -- the widened text lectured
    about currency on a pure litre drop.  The sentence is now gated on the
    bucket being non-empty.
    """
    from lsms_library.transformations import (
        UnpriceableRowsWarning, _drop_unpriceable,
    )
    v = _unpriceable_frame(['litre'] * 3)
    with pytest.warns(UnpriceableRowsWarning) as rec:
        _drop_unpriceable(v, 'kgvalue', np.array([True] * 3))
    msg = str(rec[0].message)
    assert 'dropped 3 of 3' in msg
    assert 'CURRENCY-DENOMINATED' not in msg
    assert 'A further' not in msg
    assert '0-as-missing' in msg            # the inf explanation still there


def test_case_variant_labels_with_different_factors_warn():
    """A silent 4x ambiguity becomes a reported one (GH #770 review, A2).

    ``conversion_to_kgs`` groups on the RAW label, so ``Bowl``/``bowl`` are
    two units; ``_get_kg_factors`` lower-cases and keeps whichever it merges
    first.  Deterministic, but arbitrary -- and measured corpus-wide it is
    11 live groups in 3 countries with factors differing up to 4.2x.
    """
    from lsms_library.transformations import UnitLabelCollisionWarning
    rows = []
    for m in ['A', 'B']:
        for k in range(6):
            rows.append(('2020', m, f'h{k}', 'maize', 'kg', 2.0, 10.0))
            # 'Bowl' trades at 3 kg-equivalents, 'bowl' at 1 -- same lowercase
            rows.append(('2020', m, f'h{k}', 'maize', 'Bowl', 1.0, 15.0))
            rows.append(('2020', m, f'h{k}', 'maize', 'bowl', 1.0, 5.0))
    df = pd.DataFrame(rows, columns=['t', 'm', 'i', 'j', 'u',
                                     'Quantity', 'Expenditure'])
    df = df.set_index(['t', 'm', 'i', 'j', 'u'])
    with pytest.warns(UnitLabelCollisionWarning) as rec:
        factors = _get_kg_factors(df)
    msg = str(rec[0].message)
    assert "'bowl'" in msg and 'CASE' in msg
    assert 'using' in msg                     # names the winner
    assert factors['bowl'] in (3.0, 1.0)      # one of them, deterministically


def test_no_collision_warning_for_inert_known_metric_keys():
    """``kg``/``litre`` disagreements are seeded by KNOWN_METRIC -> not noise.

    Five of the corpus's 16 raw collision groups are exactly this; reporting
    them would bury the 11 that actually decide a served factor.
    """
    from lsms_library.transformations import UnitLabelCollisionWarning
    rows = []
    for m in ['A', 'B']:
        for k in range(6):
            rows.append(('2020', m, f'h{k}', 'maize', 'kg', 2.0, 10.0))
            rows.append(('2020', m, f'h{k}', 'maize', 'Kg', 1.0, 20.0))
    df = pd.DataFrame(rows, columns=['t', 'm', 'i', 'j', 'u',
                                     'Quantity', 'Expenditure'])
    df = df.set_index(['t', 'm', 'i', 'j', 'u'])
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter('always')
        factors = _get_kg_factors(df)
    assert not [w for w in rec
                if issubclass(w.category, UnitLabelCollisionWarning)]
    assert factors['kg'] == 1                 # KNOWN_METRIC still wins


def test_drop_unpriceable_unitprice_keeps_currency_in_the_denominator():
    """``unitprice`` reads a REPORTED price, so nothing is excluded there.

    The exclusion is mode-conditional on purpose.  This test used to say the
    same of ``unitvalue``; GH #1129 (ruling @ligon 2026-11-12) moved that mode
    into the bucket, because there ``Expenditure / Quantity`` on a currency
    row is the amount over itself -- see the next test.
    """
    from lsms_library.transformations import _drop_unpriceable
    v = _unpriceable_frame(['Value'] * 4)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out = _drop_unpriceable(v, 'unitprice', np.array([True] * 4))
    tally = out.attrs['price_rows_dropped']
    assert tally['currency'] == 0
    assert tally['expected'] == 4
    assert tally['dropped_expected'] == 4
    assert tally['lost_fraction'] == 1.0


def test_drop_unpriceable_unitvalue_drops_currency_by_label():
    """GH #1129: in ``unitvalue`` a currency row is dropped even at Price 1.0,
    and tallied in the same ``currency`` bucket the ``kg*`` modes use."""
    from lsms_library.transformations import (
        UnpriceableRowsWarning, _drop_unpriceable,
    )
    v = _unpriceable_frame(['Value'] * 4).assign(Price=1.0)
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter('always')
        out = _drop_unpriceable(v, 'unitvalue', np.array([True] * 4))
    assert len(out) == 0
    tally = out.attrs['price_rows_dropped']
    assert tally['currency'] == tally['currency_expected'] == 4
    assert tally['expected'] == 0
    assert tally['lost_fraction'] == 0.0
    assert not [w for w in rec
                if issubclass(w.category, UnpriceableRowsWarning)]


# ---------------------------------------------------------------------------
# Data-gated: the measured corpus numbers (GH #770 plan, 2026-09-05)
# ---------------------------------------------------------------------------

#: Measured on `development` @ 30c06c56 with Step 1 applied (2026-09-05).
#: The GhanaLSS all-wave counts in
#: ``test_ghanalss_native_unit_modes_read_no_kg_factor`` (then named
#: ``..._unitvalue_and_units_modes_are_unaffected``) were RE-DERIVED
#: cold on 2026-09-07 after merging `development` @ 96e051c5: #785
#: canonicalised GhanaLSS ``food_acquired.j`` (5,259,320 rows cold) and every
#: table pinned here groups on ``j``.  Private ``LSMS_DATA_DIR``, no wave
#: parquet reused (GH #803).  What moved: ``unitprice`` 187,699 -> 187,674
#: and ``food_quantities(units='units')`` 1,683,305 -> 1,683,280 (-25 each).
#: ``kgvalue`` (407,478, one wave), ``unitvalue`` (1,505,752) and both
#: Panama figures reproduced exactly.  The fix itself still moves none of
#: the unit* counts (before/after delta 0, measured in-process by emptying
#: ``_CURRENCY_DENOMINATED_UNITS`` on the identical frame).
#:
#: RE-DERIVED again 2026-09-11 (private ``LSMS_DATA_DIR``, cold, all seven
#: wave scripts re-run; 5,338,617 rows) after two source-reading fixes that
#: this test was not re-run for at the time:
#:   * 87c1c252d (2026-09-09) reads GLSS3's ``s9bq1`` -- 16.2% of 1991-92's
#:     purchases, previously dropped: ``unitvalue`` 1,505,752 -> 1,513,772
#:     and ``units`` +8,020 (purchased rows; the GLSS5 change below
#:     contributes 0 to ``unitvalue``, produced rows carry no Expenditure);
#:   * ddfe2726c (2026-09-11) reads GLSS5's ``s8hq3``, the 2nd-visit
#:     own-production quantity: ``unitprice`` 187,674 -> 189,551 (+1,877)
#:     and ``units`` +1,877 (measured exactly, by recomputing on the frame
#:     minus the 21,252 restored rows: 187,674 / 1,691,300).
#: ``kgvalue`` (407,478, 2016-17 only) unchanged by both.
#:
#: RE-DERIVED again 2026-09-11 (feat/derived-values, private ``LSMS_DATA_DIR``,
#: cold) after the 1987-88/1988-89 produced side became the DERIVED 12B
#: fortnight value (``GhanaLSS::food_acquired::12b-fortnight``; see
#: tests/test_ghanalss_12b.py).  ``unitvalue`` 1,513,772 -> 1,513,769 and
#: ``units`` 1,693,177 -> 1,693,174: EXACTLY the three 1987-88 produced rows
#: whose ``MFOODCLY`` is 0, so the derived value is 0 -- ``food_acquired``
#: keeps them (71,605 rows, unchanged; served as 0 under the key), and the
#: derived tables drop them by their own ``replace(0, NaN)`` rule.  Measured
#: row-for-row: the count on the frame minus those three rows is identical.
#: ``unitprice`` (189,551) and ``kgvalue`` unchanged.
#: RE-DERIVED 2026-09-14 (PR #916, ``GhanaLSS::food_acquired::8h-farmgate``):
#: section-8H own production is now valued at the reported farmgate price
#: (``Quantity x Price``), so ``produced`` rows in the four farmgate waves have
#: an ``Expenditure`` where they had none -- which is the defect GH #913 was
#: filed about.  ``kgvalue`` 407,478 -> 568,346 and its wave set goes from one
#: wave to four; ``unitvalue`` 1,513,769 -> 1,674,641 (+160,872).
#: ``unitprice`` (189,551) and ``units`` (1,693,174) are UNCHANGED, as they must
#: be: the derivation adds a valuation, not a price and not a quantity.
#:
#: This is the fix working, not a regression.  Bisected: clean at 7b7d330fd
#: (20 passed), failing the moment #916 lands.  See CLAUDE.md, "A derived value
#: is a FIRST-CLASS value".
#: Moved again 2026-09-16 by the wave->country food-label crosswalk (#935):
#: 568,346 -> 568,624.  Seven labels that two wave vocabularies had collapsed
#: onto one country label (Rice / Rice (imported) / Rice (local), smoked fish,
#: sugar, cocoa powder, macaroni, potato, gari) are distinct rows again, so
#: every mode gains the rows the collapse had merged -- Expenditure per wave is
#: unchanged (asserted in tests/test_ghanalss_food_label_canonical.py).
#: Moved again 2026-10-18 by GH #1042: 568,624 -> 567,839 (-785).  Section 8H
#: unit code 0 ('None', the instrument's "nothing" code) now maps to the
#: missing-unit sentinel, so those own-production rows get no inferred kg and
#: drop out of the kg-denominated modes only; unitvalue/unitprice (pinned in
#: the next test) and food_acquired rows/Expenditure are unchanged.
#: Moved again 2026-10-18 by the GH #1042 count-unit follow-up: 567,839 ->
#: 568,027 (+188).  387 own-produced Chicken rows (2005-06 184, 2012-13 203)
#: on unit code 0 price like one bird and are now served on 'Single', so they
#: get the (Chicken, Single) item_unit factor (1.07 kg) and re-enter the kg
#: modes as 188 (t, i, j) cells; kgprice 188,864 -> 189,052 likewise.
#: Moved again 2026-10-18 by the GH #1042 rulings: 568,027 -> 560,023
#: (-8,004).  Egg rows on a count unit are declared no-kg
#: (GhanaLSS/_/no_kg_factor.yml) -- their inferred 0.50 kg/egg, 0.030 kg/crate,
#: ... came from a per-kg baseline built from counts mislabelled as kilograms
#: -- so they have no per-kg price: -8,012 cells (Single 6,383, Crate 1,111,
#: Piece 418, Ball 69, Dozen 30, Pair 1).  Own-produced fresh coconut on unit
#: code 0 is now 'Single' (1.0 kg): +8 cells.  kgprice 189,052 -> 187,096;
#: unitvalue/unitprice and food_acquired rows/Expenditure are unchanged.
#: NOT moved by GH #1008 / #1140 (2026-10-19): the 2016-17 8H screener gate
#: ``s8hq1 != 2`` removes only price-only rows with no unit (the "No" fills),
#: which never carried a kg factor, and the ``Unknown`` sentinel rows get
#: none -- so kgvalue stays 560,023 and kgprice 187,096 (measured, cold).
#: Moved by GH #1509 (ruling @ligon 2026-11-12, "all purchase rows"): 560,023
#: -> 538,099 (-21,924).  The kg price ratio now reads purchases only, so the
#: section-8H farmgate valuations of produced rows no longer set factors, and
#: cells only they estimated get none (1998-99 26,490 -> 20,142, 2005-06
#: 29,913 -> 18,296, 2012-13 48,662 -> 44,703, 2016-17 454,958 unchanged).
#: kgprice moves with it, 187,096 -> 151,446 (1991-92 28,754 -> 15,028).
#: Measured cold in private roots, base e5fdd2fa8 vs candidate.
#: Moved back most of the way by the same day's amendment ("Fallback rung,
#: disclosed"): a (j, u) cell with NO purchase in any wave reads the
#: separately labelled item_unit_nonpurchase rung (the item estimator on the
#: non-purchase rows alone), so 208,090 produced rows of 1991-92 to 2012-13
#: get their factor back, each equal to its e5fdd2fa8 value.  538,099 ->
#: 557,502 (1998-99 25,392, 2005-06 28,703, 2012-13 48,449, 2016-17 454,958);
#: kgprice 151,446 -> 182,675 (1991-92 26,854).  The 2,521 rows still short
#: of 560,023 (1998-99 1,098, 2005-06 1,210, 2012-13 213) are rows still
#: ``none``: 28,939 produced rows whose e5fdd2fa8 factor was u-pooled, which no
#: item-keyed rung replaces.  Measured cold in private roots, three arms
#: (e5fdd2fa8 / 6c14097e9 / 322530074).
#: Moved back to 560,023 by the second amendment ("Add a unit-level rung"):
#: those 28,939 rows read the separately labelled unit_nonpurchase rung (the
#: u-pooled ``unit`` estimator on the non-purchase rows), so every wave is at
#: its e5fdd2fa8 count again; kgprice 182,675 -> 187,096 (1991-92 28,754).
#: Measured cold in private roots, three arms (e5fdd2fa8 / 5b2496a12 /
#: ee9d6cd23).
#: 560,023 until issue 2457 (2026-12-24): the 2016-17 rows in ``Other Unit`` have no
#: weight, so no price per kilogram.  10,277 rows leave, all of 2016-17.
#: Issue 2793: +307 in 2012-13 (was 549_746), restored own-produced beverages.
#: Issue 2793, 2026-12-31: -10 in 1998-99 (was 550_053), solids by the gallon carry no kg.
GHANALSS_FOOD_PRICES_ROWS = 550_043
GHANALSS_FOOD_PRICES_WAVES = ['1998-99', '2005-06', '2012-13', '2016-17']
PANAMA_KGPRICE_ROWS = 483_661


def _country(name):
    try:
        import lsms_library as ll
        c = ll.Country(name)
        fa = c.food_acquired()
    except Exception as e:                    # pragma: no cover - no microdata
        pytest.skip(f'{name} food_acquired not buildable here: {e}')
    if fa is None or len(fa) == 0:            # pragma: no cover
        pytest.skip(f'{name} food_acquired is empty here')
    return c, fa


@pytest.mark.requires_s3
@pytest.mark.slow
def test_ghanalss_factor_map_loses_exactly_the_currency_key():
    """The provable control: ONE key moves, corpus-wide.

    "2016-17 is unchanged" would be the intuitive control and it is FALSE --
    that wave shrinks 7.13% because it too carries 31,295 grouped ``Value``
    rows.  What IS provable is that no non-currency key of the factor map
    moves.
    """
    c, fa = _country('GhanaLSS')
    u = fa.index.get_level_values('u').astype(str).str.lower()
    assert u.isin(_CURRENCY_DENOMINATED_UNITS).any(), 'no Value rows to test'
    got = _get_kg_factors(fa)
    assert not (set(got) & _CURRENCY_DENOMINATED_UNITS)
    without = fa[~u.isin(_CURRENCY_DENOMINATED_UNITS)]
    assert got == _get_kg_factors(without)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_ghanalss_food_prices_are_not_a_made_up_constant():
    """The invariant is that no price is FABRICATED -- not that waves are empty.

    Renamed 2026-09-14 (was ``..._is_one_wave_and_not_constant``) because the
    two claims came apart and only one of them was ever a policy.

    EL's ruling stands and is unchanged: "empty food prices is better than a
    made up constant."  Before that fix six waves returned 1,066,978 rows all
    carrying the single value 2.035038 -- a constant with no survey behind it.
    The assertion that guards it is the within-wave standard deviation, and it
    is untouched here.

    What was NEVER a policy is the wave COUNT.  Six waves were empty because
    GhanaLSS ``produced`` rows carried a ``Price`` and a ``Quantity`` but no
    ``Expenditure`` (GH #913) -- an absence, not a decision.  PR #916 values
    them at the reported farmgate price, so four of those waves now price, and
    the count moved from one wave to four.

    A REGISTERED DERIVATION IS NOT A FABRICATION, and that is the whole
    distinction (@ligon, 2026-09-14; CLAUDE.md "A derived value is a
    FIRST-CLASS value").  A made-up constant is unregistered, unlabelled and
    unrecoverable; ``GhanaLSS::food_acquired::8h-farmgate`` names its function,
    cites its ``raw_variables``, records its ``assumptions``, stamps
    ``Derivation`` on every row it values, and hands the untouched inputs back
    through ``derivation_inputs``.  Do not "restore" the old counts by
    excluding derived valuations from ``food_prices``.
    """
    c, _ = _country('GhanaLSS')
    p = c.food_prices()
    assert len(p) == GHANALSS_FOOD_PRICES_ROWS
    waves = sorted(set(map(str, p.index.get_level_values('t'))))
    assert waves == GHANALSS_FOOD_PRICES_WAVES
    # the defect signature was a within-wave std of exactly zero
    assert p.groupby('t')['Price'].std().min() > 0


@pytest.mark.requires_s3
@pytest.mark.slow
def test_ghanalss_native_unit_modes_read_no_kg_factor():
    """Only the kg-denominated modes touch the factor map.

    Renamed 2026-11-12 (was ``..._unitvalue_and_units_modes_are_unaffected``):
    GH #1129 / #1068 moved two of the three counts below by dropping rows by
    label, so "unaffected" no longer described the assertions (red team on
    #1509, F8).  What it pins is unchanged: no kg factor reaches these modes.

    That premise is intact -- the kg factor map still does not reach these
    modes.  ``unitvalue`` moved for an unrelated reason: it is
    ``Expenditure / Quantity``, and PR #916 gave the four farmgate waves'
    ``produced`` rows an ``Expenditure`` they did not have (1,513,769 ->
    1,674,641).

    ``unitprice`` and ``units`` are asserted UNCHANGED on purpose, and that is
    the sharper check: the derivation adds a VALUATION, so it must move the
    value-denominated mode and must not move the reported-price mode or the
    quantity mode.  A change in either of those would mean the derivation had
    overwritten survey data rather than filled a gap.
    """
    c, _ = _country('GhanaLSS')
    # #935 (2026-09-16) moves all three by the row split described at
    # GHANALSS_FOOD_PRICES_ROWS: 1,674,641 -> 1,676,093; 189,551 -> 189,656;
    # 1,693,174 -> 1,694,623.  The "unchanged" claim below is about #916's
    # derivation, and still holds: a valuation adds no reported-price or
    # quantity row.  A label split adds rows to EVERY mode, which is the
    # signature that distinguishes it from a derivation overwriting data.
    # GH #1008 (2026-10-19) moves all three again, by rows REJOINING, not by a
    # derivation: 13,380 2016-17 rows with a blank unit code were u=NaN, which
    # every derived-table groupby deleted; they are now u='Unknown' (no kg
    # factor, so kgvalue/kgprice and GHANALSS_FOOD_PRICES_ROWS do not move)
    # -- except the 12,038 of them that sat on 2016-17 Section 8H rows whose
    # screener s8hq1 is 2 ("No"), which the gate `s8hq1 != 2` (ruling on
    # #1140, @ligon 2026-10-19) removes before they reach the API: price-only
    # fills, one constant per (visit, item), recorded in
    # GhanaLSS/_/CONTENTS.org.  Net against the pre-#1008 values:
    # 1,676,093 -> 1,676,514 (+421 purchased E/Q); 189,656 -> 190,575 (+919
    # produced reported prices on u='Unknown': 879 visit-2 per-item fills on
    # "Yes" and blank screeners, 8 later-visit price-only rows, 32 with a
    # quantity); 1,694,623 -> 1,695,046 (+423).  Every added row is 2016-17
    # u='Unknown'.  (The `== 1` spelling, red-teamed in r2 and superseded,
    # served 1,676,470 / 190,514 / 1,695,001.)
    # GH #1129 / #1068 (ruling @ligon 2026-11-12, "drop and count") moves
    # unitvalue and units by rows DROPPED BY LABEL, not by a factor:
    # unitvalue 1,676,514 -> 568,130 (the 1,107,464 u='Value' rows, every one
    # at exactly 1.0, and 920 u='Unknown' rows; GLSS1-3 serve none), units
    # 1,695,046 -> 1,694,111 (935 u='Unknown' rows: 1998-99 36, 2005-06 242,
    # 2012-13 234, 2016-17 423).  unitprice was not ruled on and stays.
    # Measured cold in private roots, base e5fdd2fa8 vs candidate.
    # GH #2376: units 1,694,111 -> 1,725,734 (+31,623).  1998-99 purchases of
    # codes 108-125 were dropped (+31,564), and its two tinned milks are two
    # foods (+59); all are u='Value', so no price mode moves.
    # GH #2793: +307 / +308 / +307, all 2012-13 (were 568_130 / 190_575 /
    # 1_725_734): own-produced beverages whose label text had not matched.
    assert len(c.food_prices(units='unitvalue')) == 568_437
    assert len(c.food_prices(units='unitprice')) == 190_883
    assert len(c.food_quantities(units='units')) == 1_726_041


@pytest.mark.requires_s3
@pytest.mark.slow
def test_panama_kgprice_loses_its_currency_rows():
    """``kgprice`` calls ``_get_kg_factors`` too, so Panama moves as well.

    GhanaLSS is untouched in this mode only because its ``Value`` rows carry
    a reported ``Price`` 0.0% of the time; Panama's carry one 97.4% of the
    time, so 17,366 rows go.
    """
    c, _ = _country('Panama')
    assert len(c.food_prices(units='kgprice')) == PANAMA_KGPRICE_ROWS
    # the *value modes are untouched by #770 in Panama: its Value rows have
    # no kg anchor effect on any other unit.  MOVED 501_027 -> 490_456 by
    # GH #777 (2026-10-14): 1997's survey unit code 77 ('valor', served as
    # lowercase u='value') carried the unit code echoed into the quantity
    # slot (Quantity == 7.70 on 10,973 rows); those quantities are now NA,
    # so the 10,571 rows whose "unit value" was Expenditure / 7.70 no longer
    # exist.  kgprice/kgvalue 483,661 unchanged; unitprice 501,027 -> 490,456
    # for the same reason.  Measured cold in a private LSMS_DATA_DIR.
    # MOVED 490_456 -> 490_846 by GH #1234 (2026-10-23): 390 1997 rows whose
    # source unit is blank used to reach food_prices with a null `u` on a cold
    # build (map_index ran only on the warm read gate) and were deleted as
    # null keys; they now carry the `Unknown` sentinel cold and warm, and keep
    # their own key (none shares (t, v, i, j, s) with a genuine 'unit' row).
    # Measured on the cold integration build of 2026-10-23.
    # MOVED 490_846 -> 483_661 by GH #1129 / #1068 (ruling @ligon
    # 2026-11-12): the 6,795 u='Value' rows served at exactly 1.0 and the 390
    # u='Unknown' rows are dropped and counted (currency 17,409 / unknown 390
    # input rows in price_rows_dropped).  Measured cold in a private root.
    assert len(c.food_prices(units='unitvalue')) == 483_661
