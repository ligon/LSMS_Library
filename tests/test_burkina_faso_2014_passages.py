"""Burkina Faso 2014 EMC: four quarterly passages, four independent 7-day recalls.

GH #851 / ``.coder/charter-recall-windows.md`` §2.7.

THE BUG, in two mechanisms that had to be fixed together.  ``2014/_/data_info.yml``
reads FOUR passage files -- ``emc2014_p{1..4}_conso7jours_16032015.dta`` -- under
one ``(t, v, i, j, u, s)`` index with no recall-occasion level.  The EMC is a
CONTINUOUS survey: the same households are revisited each quarter and the food
module is re-asked, so those are four DIFFERENT measurements of the same
(household, item), not four transactions inside one 7-day window.

1. ``food_acquired`` is in ``feature._ADDITIVE_MEASURE_COLUMNS``, so without a
   ``visit`` level the passages collide on one tuple and are SUMMED into a
   single figure presented as a 7-day number.
2. Only passage 1 fields the quantity grid (``qachat``/``uachat``/``qautocons``);
   passages 2-4 record money only.  So ``u`` arrived NaN for 100% of their rows,
   and ``groupby(dropna=True)`` in ``_normalize_dataframe_index`` DELETED them
   before the sum could even happen -- 460,438 of 557,822 rows (82.5%), taking
   CFA 261,824,419 of the wave's CFA 342,110,515 reported food expenditure
   (76.5%) with them.  That is the worst instance in the corpus of the
   NaN-index-key class (CLAUDE.md "Grain Collapse" §3b).

Mechanism 2 is why mechanism 1 was invisible: the passages were never actually
summed, they were deleted.  Fixing only (1) would have been cosmetic -- the
passage-2/3/4 rows never reach the index -- so the ``Unknown`` ``u`` sentinel
(GH #842, the Niger pattern) lands with it.

INSTRUMENT NOTE.  Do NOT assert only that the delivered index is unique: the
collapse makes it unique BY CONSTRUCTION, so such an assertion passes with the
bug fully present.  These tests assert on the PRE-collapse wave frame, on the
per-passage totals being recoverable, and on conservation between the two tiers.
"""
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.country import Country
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


# Measured on a cold build, 2026-09-09 (empty LSMS_DATA_DIR, dvc-cache only).
# Re-pinned 2026-11-03 (GH #864 ruling): section C's three blocks are served
# separately, each in its own unit.  Passage 1 gains the 1,468 C06 gift rows
# (s='inkind') and 19 purchased rows whose C04 quantity the old
# (qachat - qautocons).clip(0) had zeroed and then dropped (no achat); one
# produced pair that collided on u='Unknown' now has distinct units, so the
# additive de-dup merges 129 groups, not 130.  Expenditure is unchanged.
# Re-pinned 2026-11-04 (GH #1442 ruling): C05 / C06 values are served as Expenditure
# on produced / inkind rows, which adds their money-only rows in every passage.
# Purchased rows and purchased Expenditure do not move (PASSAGE_EXPENDITURE).
N_WAVE_ROWS = 672_849                 # canonical rows extracted from the 4 files
N_DELIVERED_ROWS = 672_718            # after the lossless additive de-dup
PASSAGE_ROWS = {1: 171_810, 2: 167_137, 3: 165_373, 4: 168_529}
PASSAGE_EXPENDITURE = {1: 93_383_167.0, 2: 82_473_394.0,      # s='purchased', achat
                       3: 93_328_730.0, 4: 72_925_224.0}
PASSAGE_PRODUCED_VALUE = {1: 43_472_367.0, 2: 32_132_465.0,   # s='produced', autocons
                          3: 32_250_801.0, 4: 43_364_488.0}
PASSAGE_INKIND_VALUE = {1: 2_505_140.0, 2: 2_613_985.0,       # s='inkind', cadeau
                        3: 2_794_504.0, 4: 1_809_695.0}
PURCHASED_EXPENDITURE = 342_110_515.0
WAVE_EXPENDITURE = 503_053_960.0      # all three blocks
# Sum over all three blocks (mixed units; a conservation check, not a total).
WAVE_QUANTITY = 4_221_285.6


# ---------------------------------------------------------------------------
# 1. Configuration -- no microdata needed, so these run everywhere.
# ---------------------------------------------------------------------------

def _wave_config():
    return load_yaml(countries_root() / 'Burkina_Faso' / '2014' / '_'
                     / 'data_info.yml')


def test_visit_is_declared_in_the_country_index():
    """``visit`` must be a DECLARED index level, or ``_normalize_dataframe_index``
    drops it as an "unexpected" level and the collapse re-sums the passages."""
    scheme = load_yaml(countries_root() / 'Burkina_Faso' / '_'
                       / 'data_scheme.yml')
    index = scheme['Data Scheme']['food_acquired']['index']
    levels = [tok.strip() for tok in index.strip('() ').split(',')]
    assert levels == ['t', 'v', 'i', 'j', 'u', 's', 'visit'], index


def test_every_passage_file_stamps_its_own_visit_number():
    """The passage number lives in the FILENAME and in no source column, so it
    has to be stamped per file.  Pin the wiring: file ``p{n}`` -> ``visit_p{n}``.

    This is the test that fails if someone adds a fifth passage file, or
    re-points an override at the wrong function -- both of which silently
    re-merge two recall occasions."""
    fa = _wave_config()['food_acquired']

    # Passage 1 is the un-overridden default declared in `myvars`.
    assert fa['myvars']['visit'][-1]['mappings'] == 'visit_p1'

    stamped = {}
    for entry in fa['file']:
        if isinstance(entry, str):
            stamped[entry] = fa['myvars']['visit'][-1]['mappings']
        else:
            name, overrides = next(iter(entry.items()))
            stamped[name] = overrides['visit'][-1]['mappings']

    assert len(stamped) == 4, stamped
    for name, fn in stamped.items():
        # 'emc2014_p3_conso7jours_16032015.dta' -> '3'
        passage = name.split('_p', 1)[1][0]
        assert fn == f'visit_p{passage}', (name, fn)


def test_the_stamp_functions_return_their_passage_number():
    """``visit_p{n}`` ignores the row it is handed and returns the constant."""
    import importlib.util

    path = countries_root() / 'Burkina_Faso' / '2014' / '_' / 'mapping.py'
    spec = importlib.util.spec_from_file_location('bf2014_mapping', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    for n in (1, 2, 3, 4):
        fn = getattr(mod, f'visit_p{n}')
        assert fn(pd.Series({'zd': '0001'})) == n
        assert isinstance(fn(pd.Series({'zd': 'anything'})), int)


def test_the_hook_refuses_a_frame_with_no_passage_marker():
    """Prose is not enforcement.  If a config edit ever stops stamping ``visit``,
    the hook must RAISE rather than quietly serve a 4x-summed 7-day figure."""
    import importlib.util

    path = countries_root() / 'Burkina_Faso' / '2014' / '_' / 'mapping.py'
    spec = importlib.util.spec_from_file_location('bf2014_mapping_norefuse',
                                                  path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    df = pd.DataFrame(
        {'Quantity': [1.0], 'Expenditure': [10.0], 'Produced': [0.0]},
        index=pd.MultiIndex.from_tuples(
            [('2014', 'v1', 'h1', 'Maize', 'Kg')],
            names=['t', 'v', 'i', 'j', 'u']),
    )
    with pytest.raises(KeyError, match='visit'):
        mod.food_acquired(df)

    # ... and a NaN `visit` must raise too, not be eaten by groupby's dropna --
    # which is the same silent-deletion mechanism that was costing this wave
    # 82.5% of its rows on `u`.
    df2 = pd.DataFrame(
        {'Quantity': [1.0, 2.0], 'Expenditure': [10.0, 20.0],
         'Produced': [0.0, 0.0], 'visit': [1, None]},
        index=pd.MultiIndex.from_tuples(
            [('2014', 'v1', 'h1', 'Maize', 'Kg'),
             ('2014', 'v1', 'h2', 'Maize', 'Kg')],
            names=['t', 'v', 'i', 'j', 'u']),
    )
    with pytest.raises(ValueError, match='carry no `visit`'):
        mod.food_acquired(df2)


# ---------------------------------------------------------------------------
# 2. Delivered data.
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def burkina():
    try:
        return Country('Burkina_Faso')
    except Exception as exc:                                   # pragma: no cover
        pytest.skip(f'Burkina_Faso unavailable: {exc}')


@pytest.fixture(scope='module')
def wave_frame(burkina):
    """The PRE-collapse wave frame -- the only tier that shows what was lost."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return burkina['2014'].grab_data('food_acquired')
    except Exception as exc:                                   # pragma: no cover
        pytest.skip(f'Burkina_Faso 2014 food_acquired could not be built: '
                    f'{type(exc).__name__}: {exc}')


@pytest.fixture(scope='module')
def delivered(burkina):
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return burkina.food_acquired()
    except Exception as exc:                                   # pragma: no cover
        pytest.skip(f'Burkina_Faso food_acquired could not be built: '
                    f'{type(exc).__name__}: {exc}')


_data = pytest.mark.requires_s3


@_data
def test_wave_frame_carries_visit_one_through_four(wave_frame):
    assert 'visit' in wave_frame.index.names
    visit = wave_frame.index.get_level_values('visit')
    assert sorted(visit.unique().tolist()) == [1, 2, 3, 4]
    assert pd.api.types.is_integer_dtype(visit.dtype), visit.dtype
    assert wave_frame.groupby(level='visit').size().to_dict() == PASSAGE_ROWS


@_data
def test_no_row_carries_a_null_unit(wave_frame):
    """The ``Unknown`` sentinel (GH #842).  A NaN on the declared ``u`` level is a
    DEFERRED SILENT DELETION -- the row is served, then vanishes in whichever
    ``groupby`` runs first.  Passages 2-4 field no quantity grid at all, so
    without the sentinel every one of their rows is deleted."""
    u = wave_frame.index.get_level_values('u')
    assert pd.isna(u).sum() == 0
    assert (u.astype(str) == 'Unknown').sum() > 400_000


@_data
def test_delivered_table_keeps_the_passage_level(delivered):
    assert 'visit' in delivered.index.names
    wave = delivered.xs('2014', level='t', drop_level=False)
    visit = wave.index.get_level_values('visit')
    assert sorted(visit.unique().tolist()) == [1, 2, 3, 4]
    assert pd.api.types.is_integer_dtype(visit.dtype), visit.dtype


@_data
def test_per_passage_expenditure_is_recoverable(delivered):
    """The point of the level.  Each passage's own 7-day total must be readable
    off the delivered table -- not merged into an unmarked 28-day figure."""
    wave = delivered.xs('2014', level='t')
    for source, by_passage in (('purchased', PASSAGE_EXPENDITURE),
                               ('produced', PASSAGE_PRODUCED_VALUE),
                               ('inkind', PASSAGE_INKIND_VALUE)):
        per_passage = wave.xs(source, level='s').groupby(level='visit')['Expenditure'].sum()
        for passage, expected in by_passage.items():
            assert per_passage[passage] == pytest.approx(expected, rel=1e-9)
    # ... and the sum over passages and sources is the wave's reported total.
    assert wave['Expenditure'].sum() == pytest.approx(WAVE_EXPENDITURE, rel=1e-9)
    purchased = wave.xs('purchased', level='s')['Expenditure'].sum()
    assert purchased == pytest.approx(PURCHASED_EXPENDITURE, rel=1e-9)


@_data
def test_nothing_is_lost_and_nothing_is_manufactured(wave_frame, delivered):
    """Conservation between the extracted frame and the served table.

    The 131-row difference is the framework's ADDITIVE de-dup of genuine
    within-passage duplicate groups (the same household reporting the same item
    twice inside one passage) -- lossless by construction, which is exactly what
    the equality of the two totals proves."""
    wave = delivered.xs('2014', level='t', drop_level=False)
    assert len(wave_frame) == N_WAVE_ROWS
    assert len(wave) == N_DELIVERED_ROWS
    for col, total in (('Expenditure', WAVE_EXPENDITURE),
                       ('Quantity', WAVE_QUANTITY)):
        assert wave_frame[col].sum() == pytest.approx(total, rel=1e-9)
        assert wave[col].sum() == pytest.approx(total, rel=1e-9)


@_data
def test_the_ehcvm_waves_ask_once_and_carry_visit_one(delivered):
    """``add_visit_level``'s own use case: the single-recall waves get the
    constant 1 so every wave shares one index shape.  Their NUMBERS must be
    untouched -- adding a constant level reduces nothing."""
    for t in ('2018-19', '2021-22'):
        wave = delivered.xs(t, level='t')
        assert wave.index.get_level_values('visit').unique().tolist() == [1]
    # Re-pinned 2026-09-12 (GH #876).  These two totals used to be the raw
    # `s07bq08` sums -- 65,315,307.5 and 39,905,158.0, the value of ONE purchase
    # per row, up to 30 days old.  The served Expenditure is now the row's own
    # 7-day purchased quantity -- (s07bq03a - s07bq04 - s07bq05).clip(0), the
    # survey's own accounting identity -- times that purchase's unit value, NA
    # where the units differ.  What this test is about -- that `add_visit_level`
    # reduces nothing -- is unchanged; only the level the numbers sit at moved.
    assert delivered.xs('2018-19', level='t')['Expenditure'].sum() == \
        pytest.approx(52_466_280.38, rel=1e-6)
    # GH #2054 withholds two panel bills worth 4,799.52 in seven-day terms.
    # Issue 1965 values 7 purchases whose unit labels differ by a space (+75,210):
    # the panel contributes 27,892,046.84 and the #1276 cross-section 56,987,702.82.
    assert delivered.xs('2021-22', level='t')['Expenditure'].sum() == \
        pytest.approx(84_879_749.66, rel=1e-6)


@_data
def test_the_grain_collapse_no_longer_destroys_or_deletes(burkina):
    """The GrainCollapseWarning this cell used to raise on every cold build --
    "460,438 row(s) ... DELETED OUTRIGHT" -- must be gone, and gone because the
    index is right, not because it was silenced."""
    from lsms_library.country import GrainCollapseWarning

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        burkina.food_acquired()
    grain = [w for w in caught if issubclass(w.category, GrainCollapseWarning)
             and 'food_acquired' in str(w.message)]
    assert not grain, [str(w.message)[:200] for w in grain]


@_data
# nightly: one total through a one-country Feature() call, 122 s against a 6 s Country read. Per
# pull request the same wave total is conserved at the Country level
# (test_nothing_is_lost_and_nothing_is_manufactured, test_per_passage_expenditure_is_recoverable),
# and Feature's additive collapse of a dropped level is tested in test_gh1499_numeric_additive.py,
# test_gh871_most_complete_row.py and, on GhanaLSS visits, test_gh1008_ghanalss_null_keys.py.
@pytest.mark.nightly
def test_feature_still_sums_the_passages_for_cross_country_work(burkina):
    """The cross-country contract is UNCHANGED: ``Feature`` drops the
    non-canonical ``visit`` level and SUMS the additive columns, exactly as it
    does for GhanaLSS's repeated visits (GH #501).  The detail is kept where it
    can be seen -- at the Country level -- and collapsed where the canonical
    index has no room for it."""
    from lsms_library.feature import Feature

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        f = Feature('food_acquired')(['Burkina_Faso'])
    assert 'visit' not in f.index.names
    wave = f.xs('2014', level='t')
    assert wave['Expenditure'].sum() == pytest.approx(WAVE_EXPENDITURE, rel=1e-9)


# ---------------------------------------------------------------------------
# 3. GH #864 -- a quantity the survey did not ask for is NaN, not 0.
# ---------------------------------------------------------------------------
#
# `food_acquired_to_canonical` fills a null source quantity with 0 before
# computing the purchased quantity, so every money-only row in this wave was
# served as "bought none" -- 405,127 passage-2/3/4 rows (no quantity grid in
# those files) plus the passage-1 items the grid was not administered for.
# `food_prices` then divided by 0 and reported the wave as 64.8% unpriceable,
# blaming a 0-as-missing sentinel.  The hook now restores the NaN.

# Measured on the 2026-10-14 cold rebuild.  `qachat` is NEVER 0 where
# `achat > 0` in passage 1 (0 of 140,908).  The 219 purchased zeros that used
# to remain were the `(qachat - qautocons).clip(0)` rows; since the GH #864
# ruling (2026-11-03) C04 is served as reported and none remains.
P1_PURCHASED_NULL_QUANTITY = 43_906
P1_PURCHASED_ZERO_QUANTITY = 0
P1_INKIND_ROWS = 3_280                # C06 qcadeau > 0 or cadeau > 0 (GH #1442)
P1_PRODUCED_UNKNOWN_UNIT = 41         # C05 quantity with no uautocons
P1_INKIND_UNKNOWN_UNIT = 15           # C06 quantity with no ucadeau
# food_prices(units='unitvalue') tally (GH #864 money_only, GH #1068 unknown), re-measured
# cold for GH #1442 on the 2026-11-13 branch: the money-only groups now include passages
# 2-4 of the produced and inkind blocks.
MONEY_ONLY = (139_798 + 136_913 + 128_416        # purchased, passages 2-4
              + 23_527 + 24_934 + 37_029         # produced, passages 2-4
              + 3_775 + 3_490 + 3_049)           # inkind, passages 2-4: 500,931
# 178 purchased rows before GH #1442; +30 passage-1 produced / inkind rows that record a
# value and a quantity but no unit (measured cold, job 41271920).
UNKNOWN_PRICED = 208


def test_the_hook_serves_each_section_c_block_in_its_own_unit():
    """Config-only.  GH #864 ruling: C04 (purchases consumed), C05 (own
    production) and C06 (gifts) are DISJOINT blocks, each with its own
    quantity and unit, so the hook serves each on its own ``s`` row in its own
    unit and never subtracts one from another.  A quantity the survey did not
    ask for stays NaN (a passage-1 item with no grid; passage 2, money only)."""
    import importlib.util

    path = countries_root() / 'Burkina_Faso' / '2014' / '_' / 'mapping.py'
    spec = importlib.util.spec_from_file_location('bf2014_mapping_blocks', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    idx = pd.MultiIndex.from_tuples(
        [('2014', 'v1', 'h1', 'Maize', 'kg'),      # bought 2 kg, grew 0.5 tas
         ('2014', 'v1', 'h1', 'Sel', None),        # p1, grid not administered
         ('2014', 'v1', 'h1', 'Maize', None),      # p2, money only
         ('2014', 'v1', 'h1', 'Oeufs', None),      # p1, produced + gift only
         ('2014', 'v1', 'h2', 'Mil', 'kg')],       # bought 1 kg, grew 3 kg
        names=['t', 'v', 'i', 'j', 'u'])
    df = pd.DataFrame({'Quantity': [2.0, None, None, None, 1.0],
                       'Produced': [0.5, None, None, 3.0, 3.0],
                       'ProducedUnit': ['tas', None, None, 'unité', 'kg'],
                       'ProducedValue': [20.0, None, 30.0, 90.0, None],
                       'GiftQuantity': [None, None, None, 2.0, None],
                       'GiftUnit': [None, None, None, None, None],
                       'GiftValue': [None, 15.0, None, 60.0, None],
                       'Expenditure': [100.0, 50.0, 70.0, None, 40.0],
                       'visit': [1, 1, 2, 1, 1]}, index=idx)
    out = mod.food_acquired(df)
    q = out['Quantity']
    lv = ('i', 'j', 'u', 's', 'visit')
    # C04 as reported: no longer 2.0 - 0.5, and no longer (1.0 - 3.0).clip(0).
    assert q.xs(('h1', 'Maize', 'kg', 'purchased', 1), level=lv).iloc[0] == 2.0
    assert q.xs(('h2', 'Mil', 'kg', 'purchased', 1), level=lv).iloc[0] == 1.0
    # C05 in its OWN unit, not the purchase unit.
    assert q.xs(('h1', 'Maize', 'tas', 'produced', 1), level=lv).iloc[0] == 0.5
    assert q.xs(('h1', 'Oeufs', 'unité', 'produced', 1), level=lv).iloc[0] == 3.0
    # C06 on its own inkind row; a missing gift unit is the Unknown sentinel.
    assert q.xs(('h1', 'Oeufs', 'Unknown', 'inkind', 1), level=lv).iloc[0] == 2.0
    # Not asked -> NaN, never 0.
    assert pd.isna(q.xs(('h1', 'Sel', 'Unknown', 'purchased', 1), level=lv).iloc[0])
    assert pd.isna(q.xs(('h1', 'Maize', 'Unknown', 'purchased', 2), level=lv).iloc[0])
    # Each block's Expenditure is its own value (GH #1442): achat, autocons, cadeau.
    x = out['Expenditure']
    assert x.xs(('h1', 'Maize', 'kg', 'purchased', 1), level=lv).iloc[0] == 100.0
    assert x.xs(('h1', 'Maize', 'tas', 'produced', 1), level=lv).iloc[0] == 20.0
    assert x.xs(('h1', 'Oeufs', 'unité', 'produced', 1), level=lv).iloc[0] == 90.0
    assert x.xs(('h1', 'Oeufs', 'Unknown', 'inkind', 1), level=lv).iloc[0] == 60.0
    # A value with no quantity is a money-only row, Quantity NaN, u Unknown.
    assert x.xs(('h1', 'Maize', 'Unknown', 'produced', 2), level=lv).iloc[0] == 30.0
    assert pd.isna(q.xs(('h1', 'Maize', 'Unknown', 'produced', 2), level=lv).iloc[0])
    assert x.xs(('h1', 'Sel', 'Unknown', 'inkind', 1), level=lv).iloc[0] == 15.0
    assert pd.isna(q.xs(('h1', 'Sel', 'Unknown', 'inkind', 1), level=lv).iloc[0])
    # A quantity with no value keeps Expenditure NaN.
    assert pd.isna(x.xs(('h2', 'Mil', 'kg', 'produced', 1), level=lv).iloc[0])
    assert out['Expenditure'].sum() == 260.0 + 215.0
    assert len(out) == 10
    assert sorted(out.columns) == ['Expenditure', 'Quantity']


@_data
def test_money_only_passages_carry_nan_not_zero(delivered):
    """Passages 2-4 field no quantity grid: every purchased row is NaN, none is
    0.  Passage 1 keeps its reported quantities; since GH #864's ruling none is
    a clipped zero, its gifts are served as inkind rows, and its own-production
    rows carry their own unit (Unknown only where uautocons is blank)."""
    wave = delivered.xs('2014', level='t')
    s = wave.index.get_level_values('s')
    visit = wave.index.get_level_values('visit')
    q = wave['Quantity']
    for passage in (2, 3, 4):
        part = q[(s == 'purchased') & (visit == passage)]
        assert part.isna().all(), (passage, int(part.notna().sum()))
        assert len(part) > 100_000
    p1 = q[(s == 'purchased') & (visit == 1)]
    assert int(p1.isna().sum()) == P1_PURCHASED_NULL_QUANTITY
    assert int((p1 == 0).sum()) == P1_PURCHASED_ZERO_QUANTITY
    assert (q[s == 'produced'].dropna() > 0).all()
    s_ = np.asarray(s, dtype=object)
    v_ = np.asarray(visit)
    u_ = np.asarray(wave.index.get_level_values('u'), dtype=object)
    assert int(((s_ == 'inkind') & (v_ == 1)).sum()) == P1_INKIND_ROWS
    # Passages 2-4 field no quantity for any block, money-only rows included.
    assert q[v_ > 1].isna().all()
    has_q = q.notna().to_numpy()
    assert int(((s_ == 'produced') & (u_ == 'Unknown') & (v_ == 1) & has_q).sum()) == \
        P1_PRODUCED_UNKNOWN_UNIT
    assert int(((s_ == 'inkind') & (u_ == 'Unknown') & (v_ == 1) & has_q).sum()) == \
        P1_INKIND_UNKNOWN_UNIT


@_data
def test_food_prices_tallies_the_money_only_passages_by_design(burkina):
    """The warning must report the RESIDUAL loss, with the three money-only
    passages tallied separately -- not a 64.8% figure pinned forever."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        fp = burkina.food_prices(units='unitvalue')
    tally = fp.attrs['price_rows_dropped']
    # Passages 2-4, purchased (405,127), and since GH #1442 produced and inkind too.
    assert tally['money_only'] == MONEY_ONLY
    # GH #1068 (ruling @ligon 2026-11-12) adds the `unknown` bucket beside it:
    # priced passage-1 rows on u='Unknown', outside the money-only groups.
    assert tally['expected_gross'] - tally['expected'] == (
        tally['money_only'] + tally['unknown'] + tally['currency'])
    assert tally['unknown'] == UNKNOWN_PRICED
    # Pinned, not bounded (red team F6: `< 0.2` held by 0.0005).  Measured cold, job
    # 41271920: 0.15769 before GH #1442, 0.19950 after.  The rise is the 17,734 passage-1
    # money-only produced / inkind rows whose (t, visit, s) group also carries quantities,
    # so they count as lost rather than money_only (#864's by-design bucket is per group).
    # 0.15113 since R34 (GH #1276, 2026-12-11): the 2021-22 cross-section adds 98,884
    # priced rows and loses none, so the 61,640 lost rows are now of 407,860, not 308,976.
    assert tally['lost_fraction'] == pytest.approx(0.15113, abs=5e-5)
    assert tally['nan'] == 61_640
    # The GH #591 class: the clipped zeros were the last of it (GH #864).
    assert tally['inf'] == P1_PURCHASED_ZERO_QUANTITY
