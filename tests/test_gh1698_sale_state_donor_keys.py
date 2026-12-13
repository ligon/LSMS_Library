"""GH #1698: sale-state donor keys in ``median_price_valuation``.

Ruling (@ligon, 2026-12-01): keep the default, in which donors (rows whose
observed sale price is usable) and recipients (every row being valued) are
keyed on the same ``item_keys`` -- harvest ``condition`` on both sides.  Add
sale-state donor keying as an explicit option, here
``donor_keys={'condition': 'Condition_sold'}``.  No cross-state fallback.

Frames are synthetic.  One kilogram is sold per row, so a row's observed unit
price IS its ``Value_sold``; every expected price below is hand-computed.
"""

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import median_price_valuation

SALE = {'condition': 'Condition_sold'}
KEYS = ('j', 'condition')


def _crops(rows, sold_dtype='string'):
    """Frame indexed ``(t, i, j, condition)``, as ``crop_production`` is.

    Each row is ``(i, condition, Condition_sold, price[, v[, t]])``; a
    ``None`` price is a row with no sale.  ``Quantity`` is 2 kg everywhere.
    """
    recs = []
    for row in rows:
        i, cond, sold, price = row[:4]
        v = row[4] if len(row) > 4 else 'A'
        t = row[5] if len(row) > 5 else '2019'
        recs.append(dict(t=t, i=i, j='groundnut', condition=cond,
                         Condition_sold=sold, v=v, Region='R1',
                         Value_sold=np.nan if price is None else price,
                         Quantity=2.0))
    df = pd.DataFrame(recs)
    if sold_dtype == 'nan':
        df['Condition_sold'] = df['Condition_sold'].astype(object).where(
            df['Condition_sold'].notna(), np.nan)
    else:
        df['Condition_sold'] = df['Condition_sold'].astype(sold_dtype)
    return df.set_index(['t', 'i', 'j', 'condition'])


def _value(df, geo=('v', 'Region'), **kwargs):
    kwargs.setdefault('item_keys', KEYS)
    return median_price_valuation(
        df, list(geo), kg_qty=pd.Series(1.0, index=df.index), **kwargs)


def _prices(out):
    return out['_unit_price'].tolist()


def _same(a, b):
    """Strict equality: values, dtypes, index, NA masks, attrs."""
    pd.testing.assert_frame_equal(a, b, check_exact=True)
    assert a.attrs == b.attrs


# The ladder fixture used by (a) and (b).  Village A: two sales harvested
# unshelled but SOLD shelled (10, 12); one Farm-level sale (harvest state
# unknown_condition) sold unshelled (3); one shelled harvest with no sale.
# Village B: one shelled sale (30) and one shelled harvest with no sale.
LADDER = [
    ('a', 'unshelled', 'shelled', 10.0),
    ('b', 'unshelled', 'shelled', 12.0),
    ('c', 'unknown_condition', 'unshelled', 3.0),
    ('d', 'shelled', None, None),
    ('f', 'shelled', 'shelled', 30.0, 'B'),
    ('g', 'shelled', None, None, 'B'),
]


# ---------------------------------------------------------------------------
# (a) The default is unchanged.
# ---------------------------------------------------------------------------

def test_default_keys_both_sides_on_harvest_condition_hand_pin():
    """The default reads ``condition`` for donors and recipients alike.

    threshold=2.  unshelled: village A holds a, b (10, 12) -> 11.
    unknown_condition: only c (3), short at every rung -> national 3.
    shelled: village A has no donor, village B only f (30), Region R1 only
    f -> unconditional national 30 for d, f, g.  Passes on the base too.
    """
    out = _value(_crops(LADDER), threshold=2)
    assert _prices(out) == [11.0, 11.0, 3.0, 30.0, 30.0, 30.0]
    assert out['Value'].tolist() == [22.0, 22.0, 6.0, 60.0, 60.0, 60.0]
    assert out.attrs == {'sold_quantity_conversion':
                         {'mode': 'explicit', 'rows': 6}}


@pytest.mark.parametrize('change', ['permute', 'all_na', 'drop'])
def test_default_never_reads_condition_sold(change):
    df = _crops(LADDER)
    baseline = _value(df, threshold=2)
    changed = df.copy(deep=True)
    if change == 'permute':
        changed['Condition_sold'] = changed['Condition_sold'].iloc[::-1].to_numpy()
    elif change == 'all_na':
        changed['Condition_sold'] = pd.NA
    else:
        changed = changed.drop(columns='Condition_sold')
    _same(_value(changed, threshold=2), baseline)


@pytest.mark.parametrize('weighted', [False, True])
@pytest.mark.parametrize('unset', [None, {}])
def test_unset_option_is_the_default_path(unset, weighted):
    df = _crops(LADDER)
    extra = {}
    if weighted:
        df['w'] = [1.0, 3.0, 1.0, 1.0, 2.0, 1.0]
        extra['weight_col'] = 'w'
    _same(_value(df, threshold=2, donor_keys=unset, **extra),
          _value(df, threshold=2, **extra))


@pytest.mark.parametrize('weighted', [False, True])
def test_identity_mapping_reproduces_default_prices(weighted):
    """Pooling on the recipient's own column is the default statistic.

    The option's group-then-look-up path must compute the same cell medians
    and counts as the default's broadcast, so mapping ``condition`` to
    itself changes nothing but the disclosure.
    """
    df = _crops(LADDER)
    extra = {}
    if weighted:
        df['w'] = [1.0, 3.0, 1.0, 1.0, 2.0, 1.0]
        extra['weight_col'] = 'w'
    default = _value(df, threshold=2, **extra)
    same = _value(df, threshold=2, donor_keys={'condition': 'condition'},
                  **extra)
    pd.testing.assert_frame_equal(same, default, check_exact=True)
    assert same.attrs['donor_key_substitution'] == {'condition': {
        'column': 'condition', 'donors': 4, 'held': 0, 'moved': 0}}


# ---------------------------------------------------------------------------
# (b) The option prices recipients from donors' SALE state.
# ---------------------------------------------------------------------------

def test_sale_state_donors_price_a_different_harvest_condition():
    """Same fixture as the default pin, with sale-state donors.

    shelled donors are a, b (village A: 10, 12) and f (village B: 30).
    d (shelled, village A): village A clears threshold=2 -> 11.
    f, g (shelled, village B): village B has one donor, Region R1 has
    10, 12, 30 -> 12.  unshelled donors: only c (3), short everywhere ->
    national 3 for a and b, which were harvested unshelled.
    c is valued under its harvest key unknown_condition, which no sale
    reports -> unpriced.
    """
    df = _crops(LADDER)
    before = df.copy(deep=True)
    out = _value(df, threshold=2, donor_keys=SALE)
    assert _prices(out)[:2] == [3.0, 3.0]
    assert np.isnan(_prices(out)[2])
    assert _prices(out)[3:] == [11.0, 12.0, 12.0]
    assert out['Value'].tolist()[3:] == [22.0, 24.0, 24.0]
    assert out.attrs['donor_key_substitution'] == {'condition': {
        'column': 'Condition_sold', 'donors': 4, 'held': 0, 'moved': 3}}
    assert out.attrs['sold_quantity_conversion'] == {'mode': 'explicit',
                                                     'rows': 6}
    pd.testing.assert_index_equal(out.index, df.index, exact=True)
    pd.testing.assert_frame_equal(df, before, check_exact=True)


def test_sale_state_donors_on_the_weighted_path():
    """Weighted medians and row-count thresholds both follow donor keys.

    shelled donors a (10, w=1), b (12, w=3): village A, total 4, half 2,
    cumulative 1, 4 -> 12 for d.  Region R1 adds f (30, w=1): cumulative
    1, 4, 5 against half 2.5 -> 12 for f, g.
    """
    df = _crops(LADDER)
    df['w'] = [1.0, 3.0, 1.0, 1.0, 1.0, 1.0]
    out = _value(df, threshold=2, donor_keys=SALE, weight_col='w')
    assert _prices(out)[:2] == [3.0, 3.0]
    assert np.isnan(_prices(out)[2])
    assert _prices(out)[3:] == [12.0, 12.0, 12.0]


def test_donor_column_may_be_an_index_level_and_labels_may_repeat():
    df = _crops(LADDER).set_index('Condition_sold', append=True)
    # Collapse every household id onto one label: duplicates must be safe.
    names = df.index.names
    df.index = pd.MultiIndex.from_arrays(
        [df.index.get_level_values(n) if n != 'i' else ['hh'] * len(df)
         for n in names], names=names)
    assert df.index.duplicated().sum() > 0
    out = _value(df, threshold=2, donor_keys=SALE)
    assert np.isnan(_prices(out)[2])
    assert [p for k, p in enumerate(_prices(out)) if k != 2] == [
        3.0, 3.0, 11.0, 12.0, 12.0]


# ---------------------------------------------------------------------------
# (c) A missing donor value is held at the donor's own key; a recorded
#     sale label, unknown_condition included, is a real key.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('sold_dtype', ['string', 'object', 'nan', 'category'])
def test_missing_sale_state_keeps_the_harvest_condition(sold_dtype):
    """NA, None and NaN all mean "no sale state": the donor stays put.

    p (dried, sold state missing, 50) pools under dried, its own harvest
    key, so q (dried, no sale) gets 50.  r sold unknown_condition (7) and
    s sold shell_not_applicable (9) pool under those labels: each is a
    recorded answer, neither is missing, and they stay apart.
    """
    rows = [('p', 'dried', None, 50.0),
            ('q', 'dried', None, None),
            ('r', 'dried', 'unknown_condition', 7.0),
            ('s', 'unknown_condition', 'shell_not_applicable', 9.0),
            ('x', 'unknown_condition', None, None),
            ('y', 'shell_not_applicable', None, None)]
    out = _value(_crops(rows, sold_dtype), geo=(), threshold=1,
                 donor_keys=SALE)
    assert _prices(out) == [50.0, 50.0, 50.0, 7.0, 7.0, 9.0]
    assert out.attrs['donor_key_substitution'] == {'condition': {
        'column': 'Condition_sold', 'donors': 3, 'held': 1, 'moved': 2}}


def test_wave_without_sale_state_is_an_unchanged_control():
    """A stacked frame whose 2010 wave records no sale state.

    The column exists for 2020 only, so it is NA on every 2010 row: those
    donors are held at their harvest keys and 2010 prices exactly as the
    default does, while 2020 moves.
    """
    old = [(f'o{n}', 'unshelled', None, float(p), 'A', '2010')
           for n, p in enumerate((4, 5, 6))]
    old += [('o9', 'shelled', None, None, 'A', '2010')]
    new = [(f'n{n}', 'unshelled', 'shelled', float(p), 'A', '2020')
           for n, p in enumerate((40, 50, 60))]
    new += [('n9', 'shelled', None, None, 'A', '2020')]
    df = _crops(old + new)
    default = _value(df, threshold=1)
    option = _value(df, threshold=1, donor_keys=SALE)
    pd.testing.assert_frame_equal(option.xs('2010', drop_level=False),
                                  default.xs('2010', drop_level=False),
                                  check_exact=True)
    assert _prices(default.xs('2010'))[:3] == [5.0] * 3
    assert np.isnan(_prices(default.xs('2010'))[3])
    # 2020: the unshelled harvest rows lose their donors to shelled.
    assert np.isnan(_prices(option.xs('2020'))[:3]).all()
    assert _prices(option.xs('2020'))[3] == 50.0
    assert option.attrs['donor_key_substitution']['condition'] == {
        'column': 'Condition_sold', 'donors': 6, 'held': 3, 'moved': 3}


def test_donor_column_absent_from_the_frame_raises():
    df = _crops(LADDER).drop(columns='Condition_sold')
    with pytest.raises(ValueError, match='Condition_sold'):
        _value(df, threshold=2, donor_keys=SALE)


# ---------------------------------------------------------------------------
# (d) No cross-state fallback: even the national median is keyed on the
#     substituted state.
# ---------------------------------------------------------------------------

def test_national_fallback_stays_within_the_sale_state():
    """Every 2019 donor harvested unshelled but sold shelled.

    The default prices the unshelled harvest rows at the national median
    (20) even below threshold.  With sale-state donors no 2019 sale reports
    unshelled, so those rows stay unpriced at every rung, the unconditional
    national median included; the 2018 unshelled sales do not leak in.
    """
    rows = [(f'a{n}', 'unshelled', 'shelled', float(p), f'v{n}')
            for n, p in enumerate((10, 20, 30))]
    rows += [('z', 'unshelled', None, None, 'v9')]
    rows += [('old', 'unshelled', 'unshelled', 99.0, 'v0', '2018')]
    df = _crops(rows)
    default = _value(df, threshold=99)
    option = _value(df, threshold=99, donor_keys=SALE)
    assert _prices(default) == [20.0] * 4 + [99.0]
    assert np.isnan(_prices(option)[:4]).all()
    assert option['Value'].iloc[:4].isna().all()
    assert _prices(option)[4] == 99.0


def test_no_borrowing_from_a_populated_neighbouring_state():
    """Plenty of shelled donors cannot price an unshelled cell."""
    rows = [(f's{n}', 'shelled', 'shelled', float(n + 1)) for n in range(12)]
    rows += [('u', 'unshelled', None, None)]
    out = _value(_crops(rows), geo=('v',), threshold=10, donor_keys=SALE)
    assert _prices(out)[:12] == [6.5] * 12
    assert np.isnan(_prices(out)[12])


# ---------------------------------------------------------------------------
# Argument contract.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('bad', ['Condition_sold', [('condition',
                                                      'Condition_sold')]])
def test_donor_keys_must_be_a_mapping(bad):
    with pytest.raises(TypeError, match='donor_keys must be a mapping'):
        _value(_crops(LADDER), donor_keys=bad)


def test_donor_keys_must_name_an_item_key():
    with pytest.raises(ValueError, match="'u' is not one of item_keys"):
        _value(_crops(LADDER), donor_keys={'u': 'Unit_sold'})


@pytest.mark.parametrize('item_keys', [KEYS, ('t',) + KEYS])
def test_donor_keys_cannot_substitute_the_wave(item_keys):
    with pytest.raises(ValueError, match="wave key 't'"):
        _value(_crops(LADDER), item_keys=item_keys,
               donor_keys={'t': 'Condition_sold'})


# ---------------------------------------------------------------------------
# pool_waves=True lets another wave's sale states into a stateless wave.
# ---------------------------------------------------------------------------

def test_pooled_waves_can_move_a_wave_without_sale_state():
    """The unchanged-control property holds only while ``t`` is a key.

    2010 records no sale state: o0 (unshelled, 4) is held at unshelled.
    2020's n0 was harvested unshelled and sold shelled (40).  Pooled
    default: unshelled {4, 40} -> 22, shelled empty.  Pooled option:
    unshelled {4} -> 4, shelled {40} -> 40, so both 2010 rows move.
    Within waves, 2010 is identical under both keyings.
    """
    rows = [('o0', 'unshelled', None, 4.0, 'A', '2010'),
            ('o9', 'shelled', None, None, 'A', '2010'),
            ('n0', 'unshelled', 'shelled', 40.0, 'A', '2020'),
            ('n9', 'shelled', None, None, 'A', '2020')]
    df = _crops(rows)
    pooled_default = _value(df, geo=(), threshold=1, pool_waves=True)
    pooled_option = _value(df, geo=(), threshold=1, pool_waves=True,
                           donor_keys=SALE)
    assert _prices(pooled_default)[0::2] == [22.0, 22.0]
    assert np.isnan(_prices(pooled_default)[1::2]).all()
    assert _prices(pooled_option) == [4.0, 40.0, 4.0, 40.0]
    within_default = _value(df, geo=(), threshold=1)
    within_option = _value(df, geo=(), threshold=1, donor_keys=SALE)
    pd.testing.assert_frame_equal(within_option.xs('2010', drop_level=False),
                                  within_default.xs('2010', drop_level=False),
                                  check_exact=True)
    assert _prices(within_option.xs('2010'))[0] == 4.0


# ---------------------------------------------------------------------------
# Edge paths: a single lookup key, empty frames, sold units, zero weights.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('weighted', [False, True])
def test_single_item_key_without_a_wave(weighted):
    """No carried ``t`` and one item key: the lookup is a flat Index.

    National only, threshold=2: shelled donors a, b, f (10, 12, 30) -> 12;
    unshelled donor c (3) alone -> unconditional 3; nothing sold as
    unknown_condition, so c's own row stays unpriced.
    """
    df = _crops(LADDER).reset_index('t', drop=True)
    extra = {}
    if weighted:
        df['w'] = 1.0
        extra['weight_col'] = 'w'
    out = _value(df, geo=(), threshold=2, item_keys=('condition',),
                 donor_keys=SALE, **extra)
    assert _prices(out)[:2] == [3.0, 3.0]
    assert np.isnan(_prices(out)[2])
    assert _prices(out)[3:] == [12.0, 12.0, 12.0]


@pytest.mark.parametrize('weighted', [False, True])
def test_empty_frame(weighted):
    df = _crops(LADDER).iloc[:0]
    extra = {}
    if weighted:
        df = df.assign(w=pd.Series([], dtype='float64'))
        extra['weight_col'] = 'w'
    default = _value(df, threshold=2, **extra)
    option = _value(df, threshold=2, donor_keys=SALE, **extra)
    pd.testing.assert_frame_equal(option, default, check_exact=True)
    assert len(option) == 0
    assert option.attrs['donor_key_substitution'] == {'condition': {
        'column': 'Condition_sold', 'donors': 0, 'held': 0, 'moved': 0}}


def test_sold_unit_denominator_with_sale_state_donors():
    """The GH #824 unit path is untouched by donor keying.

    a: 200 for 2 sacks of 100 kg -> 1/kg, harvested unshelled, sold
    shelled.  b: 200 for 2 kg -> 100/kg, shelled both ways.  Default:
    unshelled {1}, shelled {100}.  Option: shelled {1, 100} -> 50.5;
    nothing sold unshelled, so the unshelled rows are unpriced.
    """
    df = pd.DataFrame({
        'j': ['groundnut'] * 4,
        'condition': ['unshelled', 'shelled', 'shelled', 'unshelled'],
        'Condition_sold': pd.array(['shelled', 'shelled', None, None],
                                   dtype='string'),
        'u': ['Kg'] * 4,
        'Unit_sold': pd.array(['Sack (100 kgs)', 'Kg', None, None],
                              dtype='string'),
        'Quantity_sold': [2.0, 2.0, np.nan, np.nan],
        'Value_sold': [200.0, 200.0, np.nan, np.nan],
        'Quantity': [10.0] * 4,
    })
    default = median_price_valuation(df, [], item_keys=KEYS, threshold=1)
    option = median_price_valuation(df, [], item_keys=KEYS, threshold=1,
                                    donor_keys=SALE)
    assert _prices(default) == [1.0, 100.0, 100.0, 1.0]
    assert np.isnan(_prices(option)[0::3]).all()
    assert _prices(option)[1:3] == [50.5, 50.5]
    assert (option.attrs['sold_quantity_conversion']
            == default.attrs['sold_quantity_conversion'])
    assert option.attrs['donor_key_substitution'] == {'condition': {
        'column': 'Condition_sold', 'donors': 2, 'held': 0, 'moved': 1}}


def test_zero_weight_donor_neither_pools_nor_counts():
    """b's weight is 0: it is not a donor, so only a's 10 prices shelled.

    threshold=2 at village level: one usable shelled donor does not
    qualify, so the shelled rows take the unconditional national 10.
    """
    rows = [('a', 'unshelled', 'shelled', 10.0),
            ('b', 'unshelled', 'shelled', 12.0),
            ('c', 'shelled', None, None)]
    df = _crops(rows)
    df['w'] = [1.0, 0.0, 1.0]
    with pytest.warns(UserWarning, match=r"1 of 2 priced rows"):
        out = _value(df, geo=('v',), threshold=2, donor_keys=SALE,
                     weight_col='w')
    assert np.isnan(_prices(out)[:2]).all()
    assert _prices(out)[2] == 10.0
    assert out.attrs['donor_key_substitution'] == {'condition': {
        'column': 'Condition_sold', 'donors': 1, 'held': 0, 'moved': 1}}
