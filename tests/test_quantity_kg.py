"""GH #378 / DESIGN_per_row_kg_quantity: exact per-row Quantity_kg carry.

A wave that supplies a per-row ``kg_factor`` (e.g. Nigeria's s10bq2_cvn)
gets a summable ``Quantity_kg`` through the canonical melt + finalize, and
``food_quantities`` prefers it over the unit->factor estimate.  Countries
that don't supply it are byte-identical to before (additive).
"""
from __future__ import annotations

import pytest

import numpy as np
import pandas as pd

from lsms_library.transformations import (
    _apply_kg_conversion,
    food_acquired_to_canonical,
    food_quantities_from_acquired,
)


def _wide(kg_factor=None):
    # one household, one item, unit 'Loaf' (no metric factor), Total=4 Produced=1
    idx = pd.MultiIndex.from_tuples([('2019', 'hh1', 'Bread', 'Loaf')],
                                    names=['t', 'i', 'j', 'u'])
    d = {'Quantity': [4.0], 'Produced': [1.0], 'Expenditure': [200.0]}
    if kg_factor is not None:
        d['kg_factor'] = [kg_factor]
    return pd.DataFrame(d, index=idx)


def test_melt_carries_quantity_kg_per_source():
    out = food_acquired_to_canonical(_wide(kg_factor=0.5), drop_columns=())
    assert 'Quantity_kg' in out.columns
    # purchased = Total-Produced = 3 -> 1.5 kg; produced = 1 -> 0.5 kg
    by_s = out.reset_index().set_index('s')['Quantity_kg'].to_dict()
    assert abs(by_s['purchased'] - 1.5) < 1e-9
    assert abs(by_s['produced'] - 0.5) < 1e-9


def test_no_kg_factor_means_no_quantity_kg_column():
    out = food_acquired_to_canonical(_wide(kg_factor=None), drop_columns=())
    assert 'Quantity_kg' not in out.columns


def test_apply_kg_conversion_prefers_precomputed():
    idx = pd.MultiIndex.from_tuples(
        [('2019', 'hh1', 'Bread', 'loaf'), ('2019', 'hh1', 'Rice', 'kg')],
        names=['t', 'i', 'j', 'u'])
    # row0: precomputed Quantity_kg=1.5 (exact); row1: NaN -> factor fallback
    df = pd.DataFrame({'Quantity': [3.0, 2.0], 'Quantity_kg': [1.5, np.nan]},
                      index=idx)
    v = _apply_kg_conversion(df, {'kg': 1.0, 'loaf': 99.0})
    # loaf row keeps the exact 1.5 (NOT 3*99); kg row filled from factor = 2.0
    assert abs(v['Quantity_kg'].iloc[0] - 1.5) < 1e-9
    assert abs(v['Quantity_kg'].iloc[1] - 2.0) < 1e-9


def test_food_quantities_uses_exact_kg():
    out = food_acquired_to_canonical(_wide(kg_factor=0.5), drop_columns=())
    fq = food_quantities_from_acquired(out, units='kgs')
    # both sources convert to kg (u='kg'); total = 1.5 + 0.5 = 2.0
    total = fq.xs('kg', level='u')['Quantity'].sum()
    assert abs(total - 2.0) < 1e-9


def test_conversion_to_kgs_uses_quantity_kg_as_baseline_excludes_from_inference():
    """Rows with an exact Quantity_kg serve as the price-per-kg baseline but
    are NOT themselves inferred (GH #378 / Malawi migration).  Without that, a
    unit whose only kg references come from exact rows couldn't be inferred."""
    from lsms_library.transformations import conversion_to_kgs
    # item 'X', region 'r', time 't': 2 exact 'heap' rows (kg known via
    # Quantity_kg) + 1 'bowl' row to infer. Same per-kg price => bowl ~ its kg.
    idx = pd.MultiIndex.from_tuples([
        ('t', 'r', 'X', 'heap'), ('t', 'r', 'X', 'heap'), ('t', 'r', 'X', 'bowl')],
        names=['t', 'm', 'i', 'u'])
    df = pd.DataFrame({
        'Expenditure': [100.0, 100.0, 200.0],
        'Quantity':    [1.0, 1.0, 1.0],
        'Quantity_kg': [2.0, 2.0, np.nan],   # heap = 2 kg exact; bowl unknown
    }, index=idx)
    out = conversion_to_kgs(df, index=['t', 'm', 'i'])
    # heap is exact -> not inferred (excluded from po); bowl inferred ~ 4 kg
    assert 'heap' not in out
    assert 'bowl' in out and out['bowl'] > 0


def test_conversion_to_kgs_unchanged_without_quantity_kg():
    """Guard: no Quantity_kg column -> identical to the legacy behavior."""
    from lsms_library.transformations import conversion_to_kgs
    idx = pd.MultiIndex.from_tuples([
        ('t', 'r', 'X', 'kg'), ('t', 'r', 'X', 'bowl')],
        names=['t', 'm', 'i', 'u'])
    df = pd.DataFrame({'Expenditure': [100.0, 200.0], 'Quantity': [1.0, 1.0]},
                      index=idx)
    out = conversion_to_kgs(df, index=['t', 'm', 'i'])
    assert 'bowl' in out and out['bowl'] > 0


@pytest.mark.requires_s3
def test_malawi_food_quantities_kg_total_preserved():
    """Malawi's kg total, re-pinned deliberately.

    The original pin (8.796e6 kg, captured 2026-06-07) was the GH #378
    migration acceptance test: the total must not move when Malawi came off
    build-time conversion onto ``Quantity_kg``.  That property is not what
    this number pins any more.

    2026-09-09, GH #850 defect (c): 2.907e6.  Malawi mints 16,912 rows of
    ``Millilitre`` and 1,217 of ``Grams``, neither spelling was in
    ``KNOWN_METRIC``, and the price-ratio inference was serving them at 0.743
    kg and 0.706 kg against a true 0.001.  Reading the label instead removes
    ~5.9e6 fictitious kilograms.  The move is a REPAIR, and the size of it is
    the argument for the repair.

    2026-09-09, GH #850 (a) + (b): 2.555e6.  Dividing by ``Quantity`` at step
    2 (the per-unit price the docstring always promised) and estimating a
    factor per ``(item, unit)`` rather than per unit label.  Malawi's
    ``Piece`` was one number for 133 food items.

    2026-09-10, GH #850 red team: 2.585e6.  ``min_reports`` now gates the
    PER-WAVE ``(t, j, u)`` estimate rather than the support summed over waves,
    so a wave that cannot support an estimate contributes none instead of
    lending its row count to waves that can.  Malawi +1.2%; Nigeria -3.1% and
    EthiopiaRHS -2.7% move the other way; the rest are under 0.5%.

    2026-09-10, @ligon arms the baseline dispersion gate at
    ``FOOD_KG_BASELINE_MAX_SPREAD = 10``: 2.583e6.  Malawi barely moves
    (-0.11%) because its refused cells are small ones; Niger +14.8% and Mali
    -11.5% are where the gate bites.

    2026-11-03, GH #1074 ruling (@ligon): 2.5678e6.  49 2019-20 rows served
    ``u = 'Unknown'`` no longer keep the IHS5 table's code-23 OTHER (SPECIFY)
    factor (Mango 29 rows at 10.99 kg per mango): -7,143.49 kg, from
    2,574,982.10 (measured at development 7c2b5ed01) to 2,567,838.62.

    2026-11-12, GH #1275 / PR #1604 (Malawi 2024-25 food): 3.2858e6.  A new
    WAVE, not a repair: 2024-25 adds 706,491.69 kg, and the older five waves
    move +0.45% (2,567,830.45 -> 2,579,311.90 kg) because the delivered kg
    factor is estimated over every wave (GH #1487), as #1604 discloses
    (+0.07% to +1.39% by wave).  Measured cold at the ISA integration batch
    (burst jobs 41254804 / 41254839 / 41254805): 3,285,803.59 once #1604 is
    merged (with sold kg and #587, which touch no Malawi file), and the same
    to the last digit once #1509's purchases-only evidence and EHCVM-2 are
    merged too.  #1604 had not run this file.

    2026-12-23, GH #2398: 3.2197e6 (-1.8%, from 3,280,013 measured cold at
    #2389).  Each food line reads its own food's published kilograms: 38,820
    lines of 2013-14, 11,587 of 2019-20 and 2,904 of 2016-17 gain a factor;
    2,235 had another food's, of which 1,406 now read their own and 829 none.  The rest of the move is the
    inferred factors, which are estimated over every wave (2004-05 -6.9%).

    2026-12-24, GH #2457 (decision B): 3.1080e6 (-3.5%).  In 2019-20 a line
    with unit OTHER (SPECIFY) reads the published figure of its own text, not
    an average over texts: soya flour in grams had the weight of a bucket.

    Skips when the Malawi food data isn't available."""
    import warnings as _w
    import lsms_library as ll
    try:
        with _w.catch_warnings():
            _w.simplefilter('ignore')
            fq = ll.Country('Malawi', preload_panel_ids=False).food_quantities(units='kgs')
    except Exception:
        import pytest
        pytest.skip('Malawi food data unavailable')
    total = float(fq.xs('kg', level='u')['Quantity'].sum())
    assert abs(total - 3.1080e6) / 3.1080e6 < 0.005, f"kg total drifted: {total}"
