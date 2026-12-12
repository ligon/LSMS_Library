"""GH #1917 (lane N): serve every experienced shock in Nigeria GHS-Panel.

Ruling 2026-12-10 (A2 (a), A3): a ``shocks`` row is served when the occurrence
screen is Yes, or when ANY follow-up asked only of experienced shocks is
recorded, whatever the screen says; ``Experienced`` is the screen as recorded
(NA where unanswered).  Before this, the W1-W4 blocks read only the coping
slots, so a Yes with no coping answer reached the finalizer as an all-null row
and was deleted (W1 226, W2 110: the 336 of the triage), and W5's post-harvest
Section 12 had no producer at all.

Data-free tier: the YAML, the wave hooks on invented rows, and the real
``Country._finalize_result``.  The ``requires_s3`` tier at the end reconciles
the held source files against the served table.
"""
from __future__ import annotations

import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Nigeria'
INDEX = ['t', 'i', 'Shock']
#: W1's withheld rank (coordinator call 2026-12-11; Nigeria/_/derivations.yml).
W1_RANK_KEY = 'Nigeria::shocks::w1-rank-withheld'
#: wave folder -> (post-planting quarter, post-harvest quarter, screen, rank)
WAVES = {'2010-11': ('2010Q3', '2011Q1', 's15aq1', None),
         '2012-13': ('2012Q3', '2013Q1', 's15aq1', 's15aq4'),
         '2015-16': ('2015Q3', '2016Q1', 's15aq1', 's15aq4'),
         '2018-19': ('2018Q3', '2019Q1', 's15aq1', 's15aq4'),
         '2023-24': ('2023Q3', '2024Q1', 's12q1', None)}


def _module(wave, name='mapping.py'):
    path = ROOT / wave / '_' / name
    spec = importlib.util.spec_from_file_location(f'gh1917_ng_{wave}_{name}', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_rule():
    path = ROOT / '_' / 'nigeria_shocks.py'
    spec = importlib.util.spec_from_file_location('gh1917_nigeria_shocks', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _shocks_block(wave):
    return load_yaml(ROOT / wave / '_' / 'data_info.yml')['shocks']


def _frame(**cols):
    n = len(next(iter(cols.values())))
    return pd.DataFrame(cols, index=pd.Index(range(n), name='row'))


# --------------------------------------------------------------- contract

def test_scheme_declares_the_new_columns():
    scheme = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['shocks']
    assert scheme['Experienced'] == 'bool'          # every wave asks the screen
    for col, kind in (('Rank', 'int'), ('Year', 'int'), ('Years', 'str'),
                      ('AffectedIncome', 'bool'), ('AffectedAssets', 'bool')):
        assert scheme[col] == {'type': kind, 'optional': True}, col


@pytest.mark.parametrize('wave', WAVES)
def test_every_wave_reads_its_screen_once_under_its_post_harvest_quarter(wave):
    pp, ph, screen, rank = WAVES[wave]
    block = _shocks_block(wave)
    assert [next(iter(f.values()))['t'] for f in block['file']] == [ph]
    assert block['idxvars'] == {'t': 'hhid', 'i': 'hhid', 'Shock': 'shock_cd'}
    myvars = block['myvars']
    assert myvars['Experienced'] == screen
    assert myvars.get('Rank') == rank
    assert ('Year' in myvars) == (wave == '2023-24')
    assert callable(getattr(_module(wave), 'shocks'))


def test_w1_rank_is_one_distinct_labelled_value():
    """Ruling 2026-12-11, item 3, option (b): the one printed question ships as
    three export columns; Rank is served where they hold exactly one distinct
    labelled value, NA where they disagree, hold an unlabelled code, or are empty."""
    myvars = _shocks_block('2010-11')['myvars']
    assert 'Rank' not in myvars
    assert [myvars[f'_fu_rank_{k}'] for k in (1, 2, 3)] == ['s15aq4a', 's15aq4b', 's15aq4c']
    rule = _load_rule()
    frame = _frame(
        _fu_rank_1=['second most severe', np.nan, 'most severe', 'most severe', 7.0, np.nan, np.nan],
        _fu_rank_2=[np.nan, 'third most severe', 'most severe', 'third most severe', np.nan,
                    np.nan, 'most severe'],
        _fu_rank_3=[np.nan, np.nan, 'most severe', np.nan, np.nan, np.nan, 6.0])
    rank = rule.w1_rank(frame, '2010-11')
    assert str(rank.dtype) == 'Int64'
    # one column / another column / three agreeing / disagree / unlabelled /
    # none / labelled beside an unlabelled code
    assert list(rank) == [2, 3, 1, pd.NA, pd.NA, pd.NA, pd.NA]
    for bad, match in (('fourth most severe', 'unrecognised rank'),
                       ('MORE SEVERE', 'unrecognised rank'),      # W2-W4 wording is not W1's
                       (2.0, 'without its label'), (7.5, 'without its label')):
        with pytest.raises(rule.NigeriaShocksError, match=match):
            rule.w1_rank(_frame(_fu_rank_1=[bad], _fu_rank_2=[np.nan], _fu_rank_3=[np.nan]), 'w')
    with pytest.raises(rule.NigeriaShocksError, match='no rank columns'):
        rule.w1_rank(_frame(Experienced=['yes']), 'w')
    # the hook serves it, and the rank columns stay membership-only helpers
    out = _module('2010-11').shocks(frame.assign(Experienced=['yes'] * 7))
    assert list(out['Rank']) == [2, 3, 1, pd.NA, pd.NA, pd.NA, pd.NA]
    assert not [c for c in out.columns if c.startswith('_fu_')]
    # a recorded rank that is withheld carries the registered key; a served rank
    # and a row with none recorded carry nothing (coordinator call 2026-12-11)
    withheld = [pd.NA, pd.NA, pd.NA, W1_RANK_KEY, W1_RANK_KEY, pd.NA, W1_RANK_KEY]
    assert rule.W1_RANK_WITHHELD == W1_RANK_KEY
    assert list(rule.w1_rank_withheld(frame, 'w')) == withheld
    assert str(out['Derivation'].dtype) == 'string'
    assert list(out['Derivation']) == withheld
    with pytest.raises(rule.NigeriaShocksError, match='raw Rank column'):
        rule.experienced_shocks(frame.assign(Experienced=['yes'] * 7, Rank=['x'] * 7), 'w',
                                rank=rank)
    with pytest.raises(rule.NigeriaShocksError, match='a Derivation column'):
        rule.experienced_shocks(frame.assign(Experienced=['yes'] * 7, Derivation=['x'] * 7),
                                'w', rank=rank, derivation=withheld)
    with pytest.raises(rule.NigeriaShocksError, match='derivation does not match'):
        rule.experienced_shocks(frame.assign(Experienced=['yes'] * 7), 'w', rank=rank,
                                derivation=withheld[:-1])


def test_w1_rank_withholding_is_registered():
    """CLAUDE.md "Derived Values": the withholding is a construction, so it is
    registered, and the hook stamps the registered key.  The served ranks (a
    decode) and the unranked rows carry none."""
    import lsms_library as ll
    from lsms_library.derivations import derivation_records
    rec = derivation_records('Nigeria')[W1_RANK_KEY]
    assert (rec.table, rec.waves, rec.columns) == ('shocks', ['2010-11'], ['Rank'])
    assert rec.function == 'lsms_library.countries.Nigeria._.nigeria_shocks:w1_rank'
    assert rec.inputs == ('lsms_library.countries.Nigeria.2010-11._.mapping:'
                          'inputs_shocks_w1_rank_withheld')
    assert {'s15aq4a', 's15aq4b', 's15aq4c'} <= set(rec.raw_variables)
    assert rec.resolve('function').__name__ == 'w1_rank'
    assert rec.resolve('inputs').__name__ == 'inputs_shocks_w1_rank_withheld'
    assert W1_RANK_KEY in ll.derivations('Nigeria').index
    scheme = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['shocks']
    assert not any(str(k).lower().startswith('derivation') for k in scheme)


@pytest.mark.parametrize('wave,years', [('2010-11', range(2007, 2012)), ('2012-13', range(2009, 2014)),
                                        ('2015-16', range(2014, 2017)), ('2018-19', range(2017, 2020))])
def test_year_flag_grids_feed_years_and_membership(wave, years):
    """Multi-valued calendar-year flags: no single Year; the rule serves them as
    Years (ruling 2026-12-11, item 2) and still counts them as follow-ups."""
    myvars = _shocks_block(wave)['myvars']
    assert 'Year' not in myvars and 'Years' not in myvars and 'Month' not in myvars
    letters = 'abcde'
    assert [myvars[f'_fu_year_{y}'] for y in years] == [f's15aq3{letters[k]}' for k in range(len(years))]


def test_years_is_albania_2012s_string():
    """Ascending, comma-joined with no space, NA where none is flagged, dtype
    string; W1 counts flag a year above 0; a recorded 0 still counts for
    membership; an unreadable cell raises."""
    rule = _load_rule()
    frame = _frame(Experienced=['yes', 'yes', '2. NO', '2. NO', 'yes', 'yes'],
                   _fu_year_2011=[np.nan, 0.0, np.nan, np.nan, 1.0, np.nan],   # W1 counts
                   _fu_year_2007=[2.0, 0.0, np.nan, 0.0, 8.0, np.nan],
                   _fu_year_2009=[1.0, np.nan, np.nan, np.nan, 3.0, np.nan])
    out = rule.experienced_shocks(frame, 'w')
    # row 3 (No, a recorded 0) is a followed-up row; row 2 (No, nothing) is not
    assert list(out.index) == [0, 1, 3, 4, 5]
    assert str(out['Years'].dtype) == 'string'
    assert out['Years'].tolist() == ['2007,2009', pd.NA, pd.NA, '2007,2009,2011', pd.NA]
    assert out['Experienced'].tolist() == [True, True, False, True, True]
    assert not [c for c in out.columns if c.startswith('_fu_')]
    w3 = rule.flagged_years(_frame(_fu_year_2016=['X', '', ' ', 'X'],
                                   _fu_year_2014=['', 'X', '', 'X']), 'w')
    assert w3.tolist() == ['2016', '2014', pd.NA, '2014,2016']
    for bad in ('Y', '1', -1.0, 1.5):
        with pytest.raises(rule.NigeriaShocksError, match='calendar-year flag'):
            rule.flagged_years(_frame(_fu_year_2017=[bad]), 'w')
    # a wave that reads no grid (W5) gets no Years column
    assert 'Years' not in rule.experienced_shocks(_frame(Experienced=['1. YES']), 'w').columns


def test_w5_block_maps_section_12():
    myvars = _shocks_block('2023-24')['myvars']
    assert [myvars[f'HowCoped{k}'] for k in range(4)] == [f's12q5_{k}' for k in range(1, 5)]
    assert myvars['Year'] == 's12q3'
    assert (myvars['AffectedIncome'], myvars['AffectedAssets']) == ('s12q4a', 's12q4b')
    # the unruled occurrence count and the out-of-scope Q6 reason are evidence only
    assert myvars['_fu_count'] == 's12q2' and myvars['_fu_reason'] == 's12q6'
    assert 'Month' not in myvars


@pytest.mark.parametrize('wave', WAVES)
def test_the_shock_naming_write_in_is_not_evidence(wave):
    """Decided 2026-12-11 (ruling item 4): the "specify other shock" write-in
    names the shock rather than following it up, so no block reads it (W3's 6
    rows answered No with only a write-in stay unserved); the coping "other,
    specify" answers (*_os) do count, where a block reads them."""
    block = _shocks_block(wave)
    read = set(block['myvars'].values()) | set(block['idxvars'].values())
    assert not read & {'shock_other', 's15aq1b'}


# --------------------------------------------------------------- the rule

@pytest.mark.parametrize('wave', ['2010-11', '2012-13', '2015-16'])
def test_membership(wave):
    rank = ['1. MOST SEVERE', np.nan, np.nan, np.nan, np.nan, np.nan] if wave != '2010-11' else None
    w1_rank = ['most severe', np.nan, np.nan, np.nan, np.nan, np.nan]
    cols = dict(HowCoped0=['a', np.nan, np.nan, np.nan, 'b', np.nan],
                HowCoped1=[np.nan] * 6, HowCoped2=[np.nan] * 6, HowCoped3=[np.nan] * 6,
                Experienced=['1. YES', '1. YES', '2. NO', '2. NO', np.nan, np.nan],
                _fu_count=[1.0, np.nan, 2.0, np.nan, np.nan, np.nan],
                _fu_other_1=['', '', '', '  ', '', ''])
    if rank is not None:
        cols['Rank'] = rank
    else:
        cols.update(_fu_rank_1=w1_rank, _fu_rank_2=[np.nan] * 6, _fu_rank_3=[np.nan] * 6)
    out = _module(wave).shocks(_frame(**cols))
    # Yes+coping, Yes bare, No with a recorded count; No bare and blank-only text drop
    assert list(out.index) == [0, 1, 2, 4]
    assert out['Experienced'].tolist() == [True, True, False, pd.NA]
    assert str(out['Experienced'].dtype) == 'boolean' and str(out['Rank'].dtype) == 'Int64'
    assert not [c for c in out.columns if c.startswith('_fu_')]
    assert out['Rank'].tolist() == [1, pd.NA, pd.NA, pd.NA]
    if wave == '2010-11':      # a served rank and none recorded: no key
        assert out['Derivation'].isna().all()
    else:
        assert 'Derivation' not in out.columns


def test_screen_and_rank_labels_of_every_release():
    rule = _load_rule()
    for label, want in (('yes', True), ('YES', True), ('1. YES', True), ('no', False),
                        ('NO', False), ('2. NO', False)):
        assert rule.decode(label, rule.SCREEN, 'occurrence', 'w') is want
    for label, want in (('MOST SEVERE', 1), ('MORE SEVERE', 2), ('SEVERE', 3),
                        ('1. MOST SEVERE', 1), ('2. MORE SEVERE', 2), ('3. SEVERE', 3)):
        assert rule.decode(label, rule.RANK, 'rank', 'w') == want
    with pytest.raises(rule.NigeriaShocksError):
        rule.decode('second most severe', rule.RANK, 'rank', 'w')   # W1's wording: W1_RANK
    for label, want in (('most severe', 1), ('second most severe', 2), ('third most severe', 3)):
        assert rule.decode(label, rule.W1_RANK, 'rank', 'w') == want
    with pytest.raises(rule.NigeriaShocksError):
        rule.decode(7.0, rule.RANK, 'rank', 'w')
    with pytest.raises(rule.NigeriaShocksError):
        rule.decode('3. DONT KNOW', rule.SCREEN, 'occurrence', 'w')


def test_refusals_and_empty_answer():
    rule = _load_rule()
    with pytest.raises(rule.NigeriaShocksError, match='occurrence screen'):
        rule.experienced_shocks(_frame(HowCoped0=['a']), 'w')
    with pytest.raises(rule.NigeriaShocksError, match='empty on every row'):
        rule.experienced_shocks(_frame(HowCoped0=['a'], Experienced=[np.nan]), 'w')
    assert not issubclass(rule.NigeriaShocksError, (ValueError, KeyError, RuntimeError))
    empty = rule.experienced_shocks(_frame(HowCoped0=pd.Series([], dtype=object),
                                           Experienced=pd.Series([], dtype=object),
                                           _fu_count=pd.Series([], dtype=float)), 'w')
    assert len(empty) == 0 and {'Experienced', 'Rank'} <= set(empty.columns)
    assert '_fu_count' not in empty.columns


def test_w4_builds_the_set_then_applies_the_rule():
    frame = _frame(Cope1=['21. DID NOTHING', np.nan, np.nan], Cope2=[np.nan] * 3,
                   Cope3=[np.nan] * 3, Cope4=[np.nan] * 3,
                   Experienced=['1. YES', '1. YES', '2. NO'],
                   Rank=['2. MORE SEVERE', np.nan, np.nan],
                   _fu_year_2017=[1.0, 0.0, np.nan], _fu_other=['', '', ''])
    out = _module('2018-19').shocks(frame)
    assert list(out.index) == [0, 1]
    assert out['HowCopedSet'].tolist() == ['21. DID NOTHING', pd.NA]
    assert out['Rank'].tolist() == [2, pd.NA]
    assert out['Years'].tolist() == ['2017', pd.NA]
    assert out[['HowCoped0', 'HowCoped1', 'HowCoped2']].isna().all().all()


def test_w5_year_and_effects():
    m = _module('2023-24')
    frame = _frame(HowCoped0=['22. DID NOTHING', '15. REDUCED FOOD CONSUMPTION'],
                   HowCoped1=[np.nan, '21. WAS COVERED BY INSURANCE POLICY'],
                   HowCoped2=[np.nan, np.nan], HowCoped3=[np.nan, np.nan],
                   Experienced=['1. YES', '1. YES'], Year=['0. 2022', '2. 2024'],
                   AffectedIncome=['1. YES', '2. NO'], AffectedAssets=['2. NO', '1. YES'],
                   _fu_count=[1.0, 3.0], _fu_other=['', ''], _fu_reason=['1. X', np.nan])
    out = m.shocks(frame)
    assert out['Year'].tolist() == [2022, 2024] and str(out['Year'].dtype) == 'Int64'
    assert out['AffectedIncome'].tolist() == [True, False]
    assert out['AffectedAssets'].tolist() == [False, True]
    assert out['Rank'].isna().all()
    bad = frame.assign(Year=['3. 2025', '0. 2022'])
    with pytest.raises(Exception, match='unrecognised s12q3 year'):
        m.shocks(bad)
    assert m.SHOCK_YEAR == {'0. 2022': 2022, '1. 2023': 2023, '2. 2024': 2024}


def test_finalizer_keeps_the_bare_yes_and_gives_it_no_filler():
    """A Yes with no follow-up survives the all-null drop on its flag alone and
    gets no coping; W5's code 22 is a did-nothing answer (member only alone)."""
    c = Country('Nigeria', preload_panel_ids=False)
    idx = pd.MultiIndex.from_tuples(
        [('2011Q1', '1', 'x'), ('2024Q1', '2', 'y'), ('2024Q1', '3', 'z')], names=INDEX)
    built = pd.DataFrame({
        'HowCoped0': pd.array([pd.NA, '22. DID NOTHING', '22. DID NOTHING'], dtype='string'),
        'HowCoped1': pd.array([pd.NA, pd.NA, '17. RELIED ON SAVINGS'], dtype='string'),
        'HowCoped2': pd.array([pd.NA] * 3, dtype='string'),
        'HowCoped3': pd.array([pd.NA] * 3, dtype='string'),
        'Experienced': pd.array([True, True, True], dtype='boolean'),
        'Rank': pd.array([pd.NA] * 3, dtype='Int64')}, index=idx)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out = c._finalize_result(built.copy(), c.resources['Data Scheme']['shocks'], 'shocks')
    out = out.reorder_levels(INDEX).sort_index()
    assert len(out) == 3
    bare = out.loc[('2011Q1', '1', 'x')]
    assert bare['Experienced'] is True or bool(bare['Experienced'])
    assert pd.isna(bare['HowCopedSet'])
    assert out.loc[('2024Q1', '2', 'y'), 'HowCopedSet'] == '22. DID NOTHING'
    assert out.loc[('2024Q1', '3', 'z'), 'HowCopedSet'] == '17. RELIED ON SAVINGS'
    assert out.loc[('2024Q1', '3', 'z'), 'HowCoped0'] == '22. DID NOTHING'


# --------------------------------------------------------------- source tier

SOURCES = {
    '2010-11': 'Post Harvest Wave 1/Household/sect15a_harvestw1.dta',
    '2012-13': 'Post Harvest Wave 2/Household/sect15a_harvestw2.dta',
    '2015-16': 'sect15a_harvestw3.dta',
    '2018-19': 'sect15a_harvestw4.dta',
    '2023-24': 'Post Harvest Wave 5/Household/sect12_harvestw5.dta',
}
#: Measured on the held files (GH #1917 lane N): screen Yes / No / unanswered,
#: rows served, rows the all-null drop used to delete, served rows answered No.
NATIVE = {'2011Q1': (2428, 0, 0, 2428, 226, 0),
          '2013Q1': (2992, 99863, 2503, 2992, 110, 0),
          '2016Q1': (2321, 89319, 9164, 2323, 0, 2),
          '2019Q1': (3870, 105668, 0, 3870, 0, 0),
          '2024Q1': (12238, 124497, 0, 12238, 12238, 0)}
#: Served rows by how many calendar-year flags they carry (0 = none flagged).
YEAR_FLAG_ROWS = {'2010-11': {0: 78, 1: 1467, 2: 461, 3: 166, 4: 68, 5: 188},
                  '2012-13': {0: 242, 1: 2182, 2: 402, 3: 110, 4: 20, 5: 36},
                  '2015-16': {0: 1, 1: 1543, 2: 503, 3: 276},
                  '2018-19': {1: 2755, 2: 1036, 3: 79}}
#: The calendar year of each grid column s15aq3a.. (variable labels).
YEAR_FLAG_YEARS = {'2010-11': range(2007, 2012), '2012-13': range(2009, 2014),
                   '2015-16': range(2014, 2017), '2018-19': range(2017, 2020)}


def _raw(wave):
    from lsms_library.local_tools import get_dataframe
    data = ROOT / wave / 'Data'
    return get_dataframe(str(data / SOURCES[wave]))


def _served_keys(raw, ph):
    """The served ``(i, Shock)`` of each raw row: ``hhid`` and ``shock_cd`` as
    ``format_id`` writes them, ``i`` re-keyed once through ``updated_ids``."""
    from lsms_library.local_tools import format_id
    ids = (Country('Nigeria').updated_ids or {}).get(ph, {})
    i = [ids.get(x, x) for x in raw['hhid'].map(format_id)]
    shock = raw['shock_cd'].astype(object).map(format_id)
    return pd.MultiIndex.from_arrays([i, shock.to_numpy()], names=['i', 'Shock'])


@pytest.fixture(scope='module')
def served():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return Country('Nigeria').shocks().reorder_levels(INDEX).sort_index()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', SOURCES)
def test_served_rows_reconcile_with_the_held_screen(wave, served):
    _, ph, screen, _ = WAVES[wave]
    yes, no, unanswered, n_served, added, served_no = NATIVE[ph]
    raw = _raw(wave)
    key = raw[screen].astype(str).str.lower().str.replace(r'^\d+\.\s*', '', regex=True)
    assert (int(key.eq('yes').sum()), int(key.eq('no').sum()), int(raw[screen].isna().sum())) \
        == (yes, no, unanswered)
    assert not raw.duplicated(['hhid', 'shock_cd']).any()
    got = served.xs(ph, level='t')
    assert len(got) == n_served
    assert int(got['Experienced'].eq(False).sum()) == served_no
    assert int(got['Experienced'].eq(True).sum()) == yes   # every Yes is served
    positions = [c for c in got if str(c).startswith('HowCoped')]
    assert int((~got[positions].notna().any(axis=1)).sum()) == (added if ph != '2024Q1' else 0)
    for level in INDEX[1:]:
        assert not got.index.get_level_values(level).isna().any()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', YEAR_FLAG_ROWS)
def test_served_years_match_the_held_grid(wave, served):
    """Years, recomputed from the held file without the rule's parser: the same
    strings on the served rows, and how many years each row flags."""
    rule = _load_rule()
    raw = _raw(wave)
    _, ph, screen, _ = WAVES[wave]
    flags = sorted(c for c in raw if c.startswith('s15aq3'))
    years = dict(zip(flags, YEAR_FLAG_YEARS[wave]))
    grid = pd.concat([pd.to_numeric(raw[c].replace({'X': 1, '': np.nan}), errors='coerce')
                      for c in flags], axis=1)
    native = grid.apply(lambda r: ','.join(str(years[c]) for c in flags if r[c] > 0) or None,
                        axis=1)
    # the served rows, by the rule itself: a Yes, or any recorded follow-up
    yes = raw[screen].astype(str).str.lower().str.contains('yes')
    followed = pd.concat([rule.recorded(raw[c]) for c in raw
                          if c.startswith('s15aq') and c != screen], axis=1).any(axis=1)
    native.index = _served_keys(raw, ph)
    native = native[(yes | followed).to_numpy()]
    n = native.map(lambda v: 0 if pd.isna(v) else v.count(',') + 1)   # None reads back as NaN
    assert n.value_counts().sort_index().to_dict() == YEAR_FLAG_ROWS[wave]
    got = served.xs(ph, level='t')['Years']
    assert str(got.dtype) == 'string'
    # row by row on (i, Shock): every served row is a native row and vice versa
    assert native.index.is_unique and got.index.is_unique
    assert set(got.index) == set(native.index)
    want = native.reindex(got.index).fillna('<none>').astype(str)
    assert (got.fillna('<none>').astype(str) == want).all()


#: W1 Rank on the held file (ruling 2026-12-11, item 3): served values, and the
#: NA rows by cause -- columns that disagree, an unlabelled code, none recorded.
W1_RANK_SERVED = {1: 1188, 2: 532, 3: 255}
W1_RANK_NA = {'disagree': 227, 'unlabelled': 9, 'none': 217}


@pytest.mark.requires_s3
def test_w1_rank_on_the_held_file(served):
    """Row by row on (i, Shock): the served rank, the registered key on exactly
    the withheld rows (227 disagree + 9 unlabelled), none on the 217 unranked,
    and derivation_inputs joining the keyed rows one to one."""
    raw = _raw('2010-11')
    labels = {'most severe': 1, 'second most severe': 2, 'third most severe': 3}

    def native(row):
        values = [v for v in row if not pd.isna(v)]
        if not values:
            return 'none', None
        if not all(isinstance(v, str) for v in values):
            return 'unlabelled', None
        if len({labels[v] for v in values}) == 1:
            return 'served', labels[values[0]]
        return 'disagree', None

    cells = [native(row) for row in raw[['s15aq4a', 's15aq4b', 's15aq4c']].astype(object)
             .itertuples(index=False)]
    keys = _served_keys(raw, '2011Q1')
    kind = pd.Series([k for k, _ in cells], index=keys)
    want = pd.Series([v for _, v in cells], index=keys, dtype='Float64')
    assert kind[kind != 'served'].value_counts().to_dict() == W1_RANK_NA
    assert want.dropna().astype(int).value_counts().to_dict() == W1_RANK_SERVED
    got = served.xs('2011Q1', level='t')
    assert len(got) == len(raw) == 2428 and set(got.index) == set(keys)
    assert got['Rank'].value_counts().to_dict() == W1_RANK_SERVED
    assert (got['Rank'].astype('Float64').fillna(-1)
            == want.reindex(got.index).fillna(-1)).all()
    withheld = kind.reindex(got.index).isin(['disagree', 'unlabelled'])
    assert int(withheld.sum()) == W1_RANK_NA['disagree'] + W1_RANK_NA['unlabelled'] == 236
    assert (got['Derivation'].fillna('').astype(str)
            == withheld.map({True: W1_RANK_KEY, False: ''})).all()
    # no other wave carries it; the attrs summary and derivation_inputs agree
    assert int(served['Derivation'].eq(W1_RANK_KEY).fillna(False).sum()) == 236
    assert served.attrs['derivations']['Nigeria'][W1_RANK_KEY]['rows'] == 236
    inputs = Country('Nigeria').derivation_inputs(W1_RANK_KEY)
    assert list(inputs.columns) == ['s15aq4a', 's15aq4b', 's15aq4c']
    assert list(inputs.index.names) == INDEX and inputs.index.is_unique and len(inputs) == 236
    keyed = served.index[served['Derivation'].eq(W1_RANK_KEY).fillna(False).to_numpy()]
    assert set(inputs.index) == set(keyed)


@pytest.mark.requires_s3
def test_w5_year_and_coping_on_the_held_file(served):
    got = served.xs('2024Q1', level='t')
    assert got['Year'].value_counts().sort_index().to_dict() == {2022: 718, 2023: 6209, 2024: 5311}
    assert got['AffectedIncome'].value_counts().to_dict() == {True: 9391, False: 2847}
    assert got['AffectedAssets'].value_counts().to_dict() == {False: 7480, True: 4758}
    assert int(got['HowCopedSet'].eq('22. DID NOTHING').sum()) == 1849
    assert int(got['HowCoped3'].notna().sum()) == 1118
    assert got['Rank'].isna().all()
    assert got['Years'].isna().all()      # W5 asks one year (Year), not a grid
