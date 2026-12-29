"""GH #637 -- Uganda plot_inputs must carry `season` in its grain.

`uganda.plot_inputs_for_wave` reads AGSEC3A (season 1) and AGSEC3B (season 2)
-- two DISTINCT plot-season questionnaires -- and, before this fix, indexed the
result on (t, i, plot, input, j) with no season level.  The same plot id
appears in both files, so an input applied in season A and again in season B
landed on ONE index tuple.  The builder's own de-dup step then

    Quantity / Quantity_purchased  ->  sum()
    Purchased / Improved           ->  max()
    u                              ->  first()

which SUMS QUANTITIES ACROSS SEASONS and picks one native unit at random.

THE FIX IS TO THE IDENTIFIER, NOT TO A REDUCER (GH #323 doctrine D1).  The
missing level is `season`, and the repo had already decided this: the sibling
`plot_labor` builder reads THE SAME TWO FILES and carries `season` explicitly,
with the reason stated in Uganda/_/data_scheme.yml --

    "collapsing the two seasons into one (plot, source) row would require
     summing across seasons (a transformation)"

-- and `crop_production` carries it too.  `plot_inputs` was the only one of the
three UNPS plot-level features that did not.

Measured cold across the 7 waves (re-derived 2026-07-21): the builder
constructs 84,489 rows.  Pre-fix it returned 83,019 of them; post-fix it
returns 84,216.  Of the 1,342 colliding tuples on the old 5-level key, 1,196
(89%) were season-A/season-B pairs.

WHAT THESE TESTS DO NOT CLAIM.  The total is NOT "every reported line-item".  At
84,216 the builder's de-dup step discarded 273 of the 84,489 rows it constructs:
135 deleted outright by ``groupby(dropna=True)`` because ``plot`` is NaN, and
138 merged away across 135 same-season duplicate groups, every one of them an
``input='Seed'`` pair from AGSEC4A.  #1358 (91ceff359, GH #1120 D3) stopped the
deletion: those 135 are now served under ``plot_id='unknown_plot'``, kept apart
by the new ``input_obs`` level, for a total of 84,351.  The 138 are the residual
(pre-fix it was 1,470), documented with per-wave counts in
``uganda.plot_inputs_for_wave`` and tracked on GH #637.  The numbers below are
POST-COLLAPSE row counts, and they are pinned so that residual cannot grow
unnoticed.

INSTRUMENT NOTE (inherited from the #323 tests -- do not undo it).  Do NOT
assert that the returned index is unique.  The builder collapses it, so
uniqueness holds BY CONSTRUCTION and such a test passes with the bug fully
present.  The bug is that ROWS DISAPPEAR and that surviving rows carry summed
quantities under a borrowed unit.  These tests assert on exact row counts and
on the specific rows that were being merged.
"""
import importlib.util as _iu
from pathlib import Path as _Path

import pandas as pd
import pytest

# `requires_s3` lives in tests/conftest.py, and importing it is fiddlier than it
# looks: the repo ROOT also has a conftest.py, so a bare `from conftest import`
# picks up the wrong one, while `from tests.conftest import` resolves against an
# INSTALLED `tests` package in site-packages and dies as `No module named
# 'tests.tests'`.  That is not hypothetical -- it is how this module failed the
# CI `unit-tests` job (run 32451080297) while passing locally, where sys.path
# ordering happens to favour the repo.  Load the sibling file by PATH, which is
# the same in every import mode; this is the pattern already merged in
# test_gh323_malawi_gb_cartesian.py and test_niger_cluster_features_geo.py.
_conftest = _iu.module_from_spec(
    _iu.spec_from_file_location(
        'lsms_tests_conftest', _Path(__file__).with_name('conftest.py')))
_conftest.__loader__.exec_module(_conftest)
requires_s3 = _conftest.requires_s3

from lsms_library.country import Country

# Building Uganda hits DVC -> S3.  The CI ``unit-tests`` job is deliberately
# data-free, so skip the module there explicitly rather than letting it error.
pytestmark = requires_s3

# Rows the API returns per wave, POST-collapse (see the module docstring: this
# is not the same as the number of reported line-items).  Pre-fix the API
# returned the sum of these MINUS 1,332: the 1,197 of the season merge
# (230/179/157/113/92/172/254 respectively) and the 135 that #1358 stopped
# deleting (the 2009-10 and 2011-12 counts in UNKNOWN_PLOT_ROWS_BY_WAVE; those
# waves were 13,993 and 12,353).
#
# GH #1988 (2026-12-18) adds the visit-B seed rows read from AGSEC4B, measured
# cold: 11,226 / 9,875 / 9,050 / 9,141 / 9,686 / 7,063 / 9,353 (65,394 in all).
# Before it the per-wave counts were 14,123 / 13,554 / 12,358 / 11,834 /
# 11,981 / 10,367 / 10,134 (84,351), and every row other than a visit-B seed
# row is unchanged by it.
#
# GH #1988 U4 (ruling 2026-12-19) then drops a visit-B seed row that repeats
# the visit-A planting (same plot, crop, quantity, unit and full planting
# date): 27 / 111 / 83 / 61 / 185 in 2011-12 ... 2019-20, 467 in all, a
# registered deletion (`Uganda::plot_inputs::seed-visit-b-repeat`; counts
# pinned in test_gh1988_uganda_seed_repeats.py).
SEED_B_REPEATS_DROPPED = {'2011-12': 27, '2013-14': 111, '2015-16': 83,
                          '2018-19': 61, '2019-20': 185}
SEED_B_ROWS_BY_WAVE = {
    wave: n - SEED_B_REPEATS_DROPPED.get(wave, 0)
    for wave, n in {
        '2009-10': 11226,
        '2010-11': 9875,
        '2011-12': 9050,
        '2013-14': 9141,
        '2015-16': 9686,
        '2018-19': 7063,
        '2019-20': 9353,
    }.items()
}
EXPECTED_ROWS_BY_WAVE = {
    '2009-10': 14123 + SEED_B_ROWS_BY_WAVE['2009-10'],
    '2010-11': 13554 + SEED_B_ROWS_BY_WAVE['2010-11'],
    '2011-12': 12358 + SEED_B_ROWS_BY_WAVE['2011-12'],
    '2013-14': 11834 + SEED_B_ROWS_BY_WAVE['2013-14'],
    '2015-16': 11981 + SEED_B_ROWS_BY_WAVE['2015-16'],
    '2018-19': 10367 + SEED_B_ROWS_BY_WAVE['2018-19'],
    '2019-20': 10134 + SEED_B_ROWS_BY_WAVE['2019-20'],
}
EXPECTED_ROWS = sum(EXPECTED_ROWS_BY_WAVE.values())          # 149_278 (149_745 before U4)

# Rows whose source plot is missing (#1358, GH #1120 D3).  2013-14's one
# season-A row was already served, with a NaN plot; see
# test_2013_14_nan_plot_seed_row_survives.  The visit-B seed rows add 266
# (2009-10), 3 (2013-14) and 5 (2015-16), each keyed by its AGSEC4B position.
UNKNOWN_PLOT_ROWS_BY_WAVE = {'2009-10': 130 + 266, '2011-12': 5, '2013-14': 1 + 3,
                             '2015-16': 5}


@pytest.fixture(scope='module')
def plot_inputs():
    """Build Uganda plot_inputs, and let a genuine build failure FAIL.

    Deliberately no ``try/except Exception -> pytest.skip``.  That shape was
    here in the first draft and it makes every test in this module vacuous:
    the most likely way for this fix to regress is for the build to raise, and
    a blanket skip reports that as green.  The only environmental reason to
    skip is missing S3 credentials, and that is handled twice over -- by the
    ``requires_s3`` marker above and by ``tests/conftest.py``'s
    ``pytest_runtest_makereport`` hook, which converts a
    ``NoCredentialsError`` (and only that, and only when credentials really
    are absent) into a skip.
    """
    return Country('Uganda').plot_inputs()


def test_season_is_an_index_level(plot_inputs):
    """`season` must be part of the grain, not folded away."""
    assert 'season' in plot_inputs.index.names, (
        f'Uganda plot_inputs index is {list(plot_inputs.index.names)} with no '
        f'`season` level.  AGSEC3A and AGSEC3B are distinct plot-SEASON '
        f'questionnaires and the same plot id appears in both, so without '
        f'`season` a season-A application and a season-B application of the '
        f'same input collapse onto one row -- summing quantities across '
        f'seasons and taking one unit at random (GH #637).'
    )


def test_both_seasons_are_present(plot_inputs):
    """Season B must actually survive -- not be silently emptied."""
    seasons = set(plot_inputs.reset_index()['season'].dropna().unique())
    assert seasons == {'A', 'B'}, f'expected seasons A and B, got {seasons}'


def test_total_row_count(plot_inputs):
    """Pin the total row count the API returns.

    NOT "every reported line-item survives" -- 138 of the 84,489 constructed
    rows are still discarded by the builder's de-dup step (see the module
    docstring).  This pins the post-collapse total so that residual cannot
    grow: pre-fix this number was 83,019, and the 1,197-row gap was the
    season-A/season-B merge; the other 135 are #1358's.  This is one of the two tests that actually
    discriminate the fix; the other is ``test_per_wave_row_counts``.
    """
    assert len(plot_inputs) == EXPECTED_ROWS, (
        f'Uganda plot_inputs has {len(plot_inputs)} rows, expected '
        f'{EXPECTED_ROWS}.  {EXPECTED_ROWS - len(plot_inputs)} row(s) are '
        f'being discarded beyond the known residual -- most likely a season-A '
        f'row and a season-B row for the same (plot, input, j) being merged '
        f'(GH #637).'
    )


def test_per_wave_row_counts(plot_inputs):
    got = plot_inputs.reset_index().groupby('t').size().to_dict()
    assert got == EXPECTED_ROWS_BY_WAVE, (
        f'per-wave plot_inputs row counts changed: {got} != '
        f'{EXPECTED_ROWS_BY_WAVE}'
    )


def test_visit_b_seed_rows_per_wave(plot_inputs):
    """GH #1988: AGSEC4B is read, so every wave serves visit-B seed rows."""
    flat = plot_inputs.reset_index()
    seed_b = flat[(flat['input'] == 'Seed') & (flat['season'] == 'B')]
    assert seed_b.groupby('t').size().to_dict() == SEED_B_ROWS_BY_WAVE


def test_a_source_missing_plot_is_the_sentinel_and_never_null(plot_inputs):
    """#1358 (GH #1120 D3).  Each source record keeps its own row and its own
    ``input_obs``, because ``unknown_plot`` does not identify a plot."""
    flat = plot_inputs.reset_index()
    assert not flat['plot_id'].isna().any()
    missing = flat[flat['plot_id'] == 'unknown_plot']
    assert missing.groupby('t').size().to_dict() == UNKNOWN_PLOT_ROWS_BY_WAVE
    assert missing['input_obs'].str.startswith('row:').all()
    assert (flat.loc[flat['plot_id'] != 'unknown_plot', 'input_obs']
            == 'unresolved_observation').all()
    assert plot_inputs.index.is_unique


def test_kilograms_are_not_summed_with_litres(plot_inputs):
    """The sharpest pre-fix symptom, on the row that showed it.

    Uganda 2009-10 household 1063000910, plot 1063000910-1-1, applied
    70 LITRES of insecticide in season A and 1 KILOGRAM in season B.  On the
    old seasonless key those two rows collided; `sum()` produced Quantity=71
    and `first()` labelled the whole thing 'Litre' -- a quantity that exists
    nowhere in the survey, in a unit that is wrong for part of it.

    Assert the exact (season, Quantity, u) TRIPLES.  Merely checking that a
    row with Quantity=70 exists passes with the bug present.
    """
    flat = plot_inputs.reset_index()
    rows = flat[(flat['t'] == '2009-10')
                & (flat['plot_id'] == '1063000910-1-1')
                & (flat['input'] == 'Insecticide')]
    if rows.empty:                                             # pragma: no cover
        # NOT a skip: if the build succeeded at all, this insecticide pair is
        # in it.  Its disappearance is the regression, not a missing fixture.
        pytest.fail('household 1063000910 / plot 1063000910-1-1 / Insecticide '
                    'is absent from Uganda plot_inputs; it is present in '
                    'AGSEC3A (70 Litre) and AGSEC3B (1 Kg) of 2009-10')
    got = {(r['season'], float(r['Quantity']), r['u'])
           for _, r in rows.iterrows() if pd.notna(r['Quantity'])}
    expected = {('A', 70.0, 'Litre'), ('B', 1.0, 'Kg')}
    assert got == expected, (
        f'expected the season-A (70 Litre) and season-B (1 Kg) insecticide '
        f'applications to stay SEPARATE; got {got}.  A single row carrying '
        f'Quantity=71.0 means kilograms were summed with litres by the '
        f'seasonless collapse (GH #637).'
    )


def test_2013_14_nan_plot_seed_row_survives(plot_inputs):
    """Pin the one non-season row-count change, so it is not a silent effect.

    Adding `season` makes the 2013-14 index unique, so the builder's de-dup
    collapse no longer runs in that wave -- and therefore no longer DELETES a
    row whose `plot` is NaN via ``groupby(..., dropna=True)``.  So one of the
    "+113 recovered" rows in 2013-14 is not a season split at all, and
    2013-14's `Quantity` total rises by 3.0 (335,392.005 -> 335,395.005).
    Every other wave's total is unchanged, which is why "Quantity totals are
    unchanged" is not a true statement about this change.

    Fails pre-fix: the row is not in the output at all.  Since #1358 (GH #1120
    D3) its missing plot is served as ``unknown_plot``, not NaN.
    """
    flat = plot_inputs.reset_index()
    # Visit A only: since GH #1988 AGSEC4B contributes visit-B seed rows,
    # including unknown-plot ones, which this pin predates.
    flat = flat[~((flat['input'] == 'Seed') & (flat['season'] == 'B'))]
    row = flat[(flat['t'] == '2013-14') & (flat['plot_id'] == 'unknown_plot')
               & (flat['input'] == 'Seed') & (flat['j'] == 'Cassava')]
    assert len(row) == 1, (
        f'expected exactly one 2013-14 unknown-plot Seed/Cassava row (household '
        f'2113000606, Quantity 3.0, "Sack (100 kgs)"); got {len(row)}.  '
        f'Pre-fix it was deleted by `groupby(dropna=True)` inside the de-dup '
        f'collapse (GH #637).'
    )
    assert float(row['Quantity'].iloc[0]) == 3.0
    total = flat.loc[flat['t'] == '2013-14', 'Quantity'].sum()
    assert round(float(total), 3) == 335395.005, (
        f'2013-14 Quantity total is {total}, expected 335395.005 '
        f'(pre-fix: 335392.005)'
    )


def test_no_row_merges_two_seasons_of_the_same_input(plot_inputs):
    """Every 5-key duplicate differs by `season` -- a WEAK test, stated so.

    HONEST LABEL (adversarial review, 2026-07-21).  This does NOT test that
    quantities stopped being summed across seasons, despite what an earlier
    docstring here implied.  The builder collapses on the full 6-key, so any
    surviving (t, i, plot, input, j) duplicate MUST differ on `season` by
    construction, and the ``(per_group > 1).all()`` assertion is therefore
    close to tautological on any frame the builder can produce.

    What it does still catch is one real regression: both source files being
    tagged with the same season (or `season` becoming constant), which empties
    the 5-key duplicate set and trips the ``both.empty`` branch below.

    The tests that actually discriminate the fix are ``test_total_row_count``
    and ``test_per_wave_row_counts`` (exact counts, 84,351 vs the pre-fix
    83,019) and ``test_kilograms_are_not_summed_with_litres`` (the specific
    merged rows).

    Known plots only: since #1358 two records with no plot can share
    ``unknown_plot`` in one season (11 groups, all 2009-10 Seed), which is not a
    merge; ``input_obs`` keeps them apart
    (``test_a_source_missing_plot_is_the_sentinel_and_never_null``).
    """
    flat = plot_inputs.reset_index()
    flat = flat[flat['plot_id'] != 'unknown_plot']
    key = ['t', 'i', 'plot_id', 'input', 'j']
    both = flat[flat.duplicated(key, keep=False)]
    if both.empty:                                             # pragma: no cover
        pytest.fail('no plot-input appears in both seasons -- the fixture '
                    'looks wrong, since season B carries >4,000 rows')
    per_group = both.groupby(key)['season'].nunique()
    assert (per_group > 1).all(), (
        f'{int((per_group <= 1).sum())} duplicated (t,i,plot,input,j) groups '
        f'do NOT differ by season, so `season` is not what separates them; '
        f'the grain is still incomplete (GH #637).'
    )
