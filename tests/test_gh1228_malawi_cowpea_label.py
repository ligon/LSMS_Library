"""Malawi: code 48 lines whose crop text says cowpea get a cowpea label (GH #1228).

Historical seasonal Module G has no cowpea code, so respondents who grew it were
coded 48 OTHER (SPECIFY) and served ``crop = 'Other'``.  2010-11 carries the name
on the row (``ag_g0d_os``; ruling 2026-11-04, the smallest step).  2016-17 / 2019-20
carry it in Module D question 20's "Other Crop" text; the ruling of 2026-11-12
("Join D, single-text only") names a line from D only where its plot has exactly
one text, and a code-48 sale follows the household's lines.  2013-14 (no text
held) stays 'Other'. In 2010-11 only, G48's own ``ag_g0d_os`` also admits
NSEULA (2026-12-01) and MSEWULA (2026-12-27). The 2016-17 cross-section
admits COWPEAS(NSEULA) only through the single-text D20 rule (#1724).

Static synthetic tier, plus a source-gated tier whose oracles read Modules G and
D directly.
"""
import ast
import importlib.util

import pandas as pd
import pytest

from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
LABEL = 'Cowpea (Khobwe)'
# Historical crop producers, including the 2013-14 no-text control.
WAVES = ['2010-11', '2013-14', '2016-17', '2019-20']
TEXT_WAVES = {'2010-11', '2016-17', '2019-20'}
MODERN_WAVE = '2024-25'


@pytest.fixture(scope='module')
def malawi():
    path = MALAWI / '_' / 'malawi.py'
    spec = importlib.util.spec_from_file_location('malawi_gh1228', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _g(codes, texts):
    n = len(codes)
    return pd.DataFrame({'hhid': [f'h{k}' for k in range(n)], 'plotkey': ['R1'] * n,
                         'code': codes, 'text': texts, 'q': [10.0] * n, 'unit': [1] * n,
                         'cond': [1] * n, 'seed': [2.0] * n, 'seed_u': [2] * n})


def _harvest(malawi, g, **kw):
    return malawi._harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='code',
                                 qty='q', unit='unit', condition='cond', t='2010-11', **kw)


def test_a_line_whose_own_text_says_cowpea_gets_the_label(malawi):
    out = _harvest(malawi, _g([48], ['COWPEAS']), crop_text='text')
    assert out['crop'].tolist() == [LABEL]
    assert out.attrs['crop_text_recovered'] == 1


def test_what_was_recorded_stays(malawi):
    """The code, the variety and the observation key still say 48."""
    plain = _harvest(malawi, _g([48], ['COWPEAS']))
    named = _harvest(malawi, _g([48], ['COWPEAS']), crop_text='text')
    assert plain['crop'].tolist() == ['Other']
    for column in ('_crop_code', 'production_obs', 'crop_variety', 'Quantity', 'u'):
        assert named[column].tolist() == plain[column].tolist(), column
    assert named['production_obs'].tolist() == ['reported:G:48']


@pytest.mark.parametrize('code, text, expected', [
    (48, 'NSEULA', 'Other'),      # admitted only from 2010-11's own G column, below
    (48, 'MSEWULA', 'Other'),
    (48, 'NKHOBWE', 'Other'),     # the food label attests khobwe, not this spelling
    (48, '', 'Other'),
    (48, None, 'Other'),
    (36, 'COWPEAS', 'Pigeon Pea (Nandolo)'),   # a coded crop is not a residue
])
def test_nothing_else_moves(malawi, code, text, expected):
    out = _harvest(malawi, _g([code], [text]), crop_text='text')
    assert out['crop'].tolist() == [expected]
    assert out.attrs['crop_text_recovered'] == 0


def test_the_text_is_normalised_before_it_is_matched(malawi):
    out = _harvest(malawi, _g([48], ['  cowpeas ']), crop_text='text')
    assert out['crop'].tolist() == [LABEL]


def test_a_sale_coded_48_stays_attached_to_the_line_it_attached_to(malawi):
    """The attach keys on the code, so naming the crop detaches nothing (the
    historical proposal, a synthetic code, would have)."""
    i_mod = pd.DataFrame({'hhid': ['h0'], 'code': [48], 'sold': [1], 'qs': [5.0],
                          'vs': [100.0], 'us': [1], 'cs': [1]})
    sale = [malawi._sale_block(i_mod, hhid='hhid', cropcode='code', sold_flag='sold',
                               qty_sold='qs', value_sold='vs', unit_sold='us',
                               condition='cs')]
    plain = malawi.assemble_crop_production('2010-11', [_harvest(malawi, _g([48], ['COWPEAS']))], sale)
    named = malawi.assemble_crop_production(
        '2010-11', [_harvest(malawi, _g([48], ['COWPEAS']), crop_text='text')], sale)
    assert named['Quantity_sold'].tolist() == plain['Quantity_sold'].tolist() == [5.0]
    assert named['Value_sold'].tolist() == plain['Value_sold'].tolist() == [100.0]
    assert named.index.get_level_values('crop').tolist() == [LABEL]
    assert named.attrs['crop_text_recovered'] == 1


def test_a_cowpea_line_and_an_nseula_line_are_not_summed_as_one_crop(malawi):
    g = _g([48, 48], ['COWPEAS', 'NSEULA'])
    g['hhid'] = 'h0'
    out = malawi.assemble_crop_production('2010-11', [_harvest(malawi, g, crop_text='text')], [])
    assert sorted(out.index.get_level_values('crop')) == [LABEL, 'Other']


def test_the_seed_row_of_the_same_line_carries_the_same_label(malawi):
    out = malawi._seed_block(_g([48, 48], ['COWPEAS', 'NSEULA']), hhid='hhid',
                             plotkey='plotkey', cropcode='code', qty='seed', unit='seed_u',
                             t='2010-11', crop_text='text')
    assert out['crop'].tolist() == [LABEL, 'Other']


# --- NSEULA, 2010-11's own Module G text only (ruling 2026-12-01) -----------

OWN = 'ag_g0d_os'


def _own(codes, texts):
    """``_g`` with its text under 2010-11 Module G's own specify column."""
    return _g(codes, texts).rename(columns={'text': OWN})


def test_nseula_on_code_48_in_the_own_g_text_is_cowpea(malawi):
    plain = _harvest(malawi, _own([48], ['NSEULA']))
    out = _harvest(malawi, _own([48], ['NSEULA']), crop_text=OWN)
    assert out['crop'].tolist() == [LABEL]
    assert out.attrs['crop_text_recovered'] == 1
    assert out.attrs['crop_text_left_other'] == {}
    for column in ('_crop_code', 'production_obs', 'crop_variety', 'Quantity', 'u', 'condition'):
        assert out[column].tolist() == plain[column].tolist(), column
    assert out['production_obs'].tolist() == ['reported:G:48']


@pytest.mark.parametrize('code, text, named', [
    (48, ' nseula ', True),            # the existing normaliser, nothing looser
    (48, 'MSEWULA', True),             # IHS3's own G48 only (#1724, 2026-12-27)
    (48, 'NKHOBWE', False),
    (48, 'COWPEAS(NSEULA)', False),    # exact strings only
    (48, 'NSEULA BEANS', False),
    (42, 'NSEULA', False),             # no other codes: measured once each on 42 and 46
    (46, 'NSEULA', False),
])
def test_the_own_g_admission_is_exact_and_code_48_only(malawi, code, text, named):
    out = _harvest(malawi, _own([code], [text]), crop_text=OWN)
    coded = _harvest(malawi, _own([code], [text]))
    assert out['crop'].tolist() == ([LABEL] if named else coded['crop'].tolist())
    assert out.attrs['crop_text_recovered'] == int(named)


def test_no_other_text_column_admits_nseula(malawi):
    """No global alias: the table every route reads does not carry the name, and the
    Module D route's column (and the inputs callable's) cannot reach the own-G entry."""
    assert 'NSEULA' not in malawi._CROP_TEXT_RECODE
    assert malawi._OWN_G_CROP_TEXT_RECODE == {OWN: {'NSEULA': LABEL}}
    for column in (malawi.D20_TEXT_COL, '_crop_text', 'text', 'ag_g0e_oth'):
        g = _g([48], ['NSEULA']).rename(columns={'text': column})
        label, named = malawi.derive_cowpea_from_crop_text(
            pd.Series(['Other'], dtype='string'), g, 'code', column)
        assert label.tolist() == ['Other'] and not named.any(), column


def test_only_the_2010_11_sources_hand_over_the_own_g_column(malawi):
    """`ag_g0d_os` is IHS3 2010-11 Module G's: no other wave script or source names it."""
    srcs = {w: [h.get('gcrop_text') for h in hs] for w, hs in malawi._CROP_SALE_SOURCES.items()}
    assert {w for w, cols in srcs.items() if OWN in cols} == {'2010-11'}
    scripts = {p.relative_to(MALAWI).parts[0] for p in MALAWI.glob('*/_/*.py')
               if OWN in p.read_text()}
    assert scripts == {'2010-11'}


def test_an_nseula_line_takes_its_sale_and_the_key(malawi):
    """The 2010-11 case: a single-plot NSEULA line keeps its code-48 sale (the attach
    keys on the code) and carries the relabel's key."""
    i_mod = pd.DataFrame({'hhid': ['h0'], 'code': [48], 'sold': [1], 'qs': [5.0],
                          'vs': [100.0], 'us': [1], 'cs': [1]})
    sale = [malawi._sale_block(i_mod, hhid='hhid', cropcode='code', sold_flag='sold',
                               qty_sold='qs', value_sold='vs', unit_sold='us', condition='cs')]
    plain = malawi.assemble_crop_production('2010-11', [_harvest(malawi, _own([48], ['NSEULA']))], sale)
    out = malawi.assemble_crop_production(
        '2010-11', [_harvest(malawi, _own([48], ['NSEULA']), crop_text=OWN)], sale)
    assert out.index.get_level_values('crop').tolist() == [LABEL]
    assert plain.index.get_level_values('crop').tolist() == ['Other']
    for column in ('Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold', 'Condition_sold'):
        assert out[column].tolist() == plain[column].tolist(), column
    assert out['Derivation'].tolist() == [KEY]
    for k in ('sale_suppressed', 'sale_basis_mismatch', 'sale_basis_ladder', 'sale_farm_level'):
        assert out.attrs[k] == plain.attrs[k], k


@pytest.mark.parametrize('texts, expected', [
    (['NSEULA', 'NSEULA'], LABEL),     # every code-48 line of the household is cowpea
    (['NSEULA', 'COWPEAS'], LABEL),
    (['NSEULA', 'MSEWULA'], LABEL),    # two admitted names on IHS3 G48
    (['NSEULA', 'NKHOBWE'], 'Other'),  # still disagree: the table's label
])
def test_a_farm_level_sale_follows_the_households_own_g_lines(malawi, texts, expected):
    g = _own([48, 48], texts)
    g['hhid'], g['plotkey'] = 'h0', ['R1', 'R2']
    h = _harvest(malawi, g, crop_text=OWN)
    out = malawi.assemble_crop_production('2010-11', [h], _sale(malawi, [48]))
    plots = out[out.index.get_level_values('plot_id') != malawi.FARM_LEVEL]
    assert sorted(plots.index.get_level_values('crop')) == sorted(
        LABEL if t in ('NSEULA', 'COWPEAS', 'MSEWULA') else 'Other' for t in texts)
    farm = out.xs(malawi.FARM_LEVEL, level='plot_id')
    assert farm.index.get_level_values('crop').tolist() == [expected]
    assert farm['Value_sold'].tolist() == [100.0]


@pytest.mark.parametrize('wave,middle', [(None, 'Other'), ('2010-11', LABEL)])
def test_the_seed_row_of_an_nseula_line_carries_the_label_and_key(malawi, wave, middle):
    g = _own([48, 48, 48], ['NSEULA', 'MSEWULA', 'COWPEAS'])
    seed = malawi._seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='code', qty='seed',
                              unit='seed_u', t=wave, crop_text=OWN, source_ref='dvc:invented:hash',
                              source_half='invented', row_positions=[0, 1, 2])
    out = malawi.assemble_plot_inputs('2010-11', [seed]).reset_index()
    assert out['crop'].tolist() == [LABEL, middle, LABEL]
    assert out['Derivation'].astype('string').fillna('').tolist() == [
        SEED_KEY, SEED_KEY if middle == LABEL else '', SEED_KEY]
    assert out['Quantity'].tolist() == [2.0, 2.0, 2.0]


def test_the_label_is_the_food_tables_and_reserves_no_code(malawi):
    from lsms_library.local_tools import all_dfs_from_orgfile
    tables = all_dfs_from_orgfile(MALAWI / '_' / 'categorical_mapping.org')
    food = tables['harmonize_food']
    assert set(malawi._CROP_TEXT_RECODE.values()) <= set(food['Preferred Label'])
    for extra in malawi._OWN_G_CROP_TEXT_RECODE.values():
        assert set(extra.values()) <= set(food['Preferred Label'])
    assert LABEL not in set(tables['harmonize_crop']['Preferred Label'])


def _block_calls(wave, script, block):
    tree = ast.parse((MALAWI / wave / '_' / f'{script}.py').read_text())
    return [n for n in ast.walk(tree) if isinstance(n, ast.Call)
            and getattr(n.func, 'id', None) == block]


#: What each wave hands the G blocks as ``crop_text``: its own G column, the
#: plot's Module D text (a Name), or nothing (2013-14 holds no text).
CROP_TEXT_SOURCE = {'2010-11': "'ag_g0d_os'", '2013-14': None,
                    '2016-17': 'D20_TEXT_COL', '2019-20': 'D20_TEXT_COL'}


@pytest.mark.parametrize('wave', WAVES)
@pytest.mark.parametrize('script, block', [('crop_production', '_harvest_block'),
                                           ('plot_inputs', '_seed_block')])
def test_each_wave_reads_the_ruled_crop_text(wave, script, block):
    """The rulings' scope, as a rule: 2010-11 its own text, 2016-17 / 2019-20 Module D's."""
    calls = _block_calls(wave, script, block)
    assert calls
    passes = [ast.unparse(k.value) for call in calls for k in call.keywords if k.arg == 'crop_text']
    expected = CROP_TEXT_SOURCE[wave]
    assert passes == ([expected] if expected else [])
    src = (MALAWI / wave / '_' / f'{script}.py').read_text()
    assert ('attach_module_d_text(g, d' in src) == (expected == 'D20_TEXT_COL')


# --- the Module D join (GH #1228, ruling 2026-11-12) ------------------------

def _gd(texts, slot_codes, g_codes=(48,), d_rows=1):
    """One plot; ``texts`` the D "Other Crop" texts, ``slot_codes`` D20's codes."""
    g = pd.DataFrame({'hhid': ['h0'] * len(g_codes), 'gardenid': ['RG01'] * len(g_codes),
                      'plotid': ['R01'] * len(g_codes), 'crop_code': list(g_codes),
                      'q': [10.0] * len(g_codes), 'unit': [1] * len(g_codes),
                      'cond': [3] * len(g_codes), 'plotkey': ['RG01_R01'] * len(g_codes)})
    slots = list(slot_codes) + [None] * (5 - len(slot_codes))
    row = {'hhid': 'h0', 'gardenid': 'RG01', 'plotid': 'R01',
           **{f'ag_d20{x}': s for x, s in zip('abcde', slots)},
           'ag_d20_oth': texts[0] if texts else '',
           'ag_d20b_oth': texts[1] if len(texts) > 1 else ''}
    return g, pd.DataFrame([row] * d_rows)


@pytest.mark.parametrize('texts, slots, g_codes, d_rows, reason', [
    (['COW PEAS'], [1, 48], (48,), 1, 'single'),
    (['COWPEAS'], [48], (48,), 1, 'single'),
    # 2019-20 XS: "Other Crop 2" (ag_d20b_oth) is code 49's text (D20: 48 OTHER SPECIFY 1,
    # 49 OTHER SPECIFY 2), so a plot naming both Other crops has two texts and keeps 'Other'.
    (['COW PEAS', 'NKHAKA'], [48, 49], (48,), 1, 'multi_text'),
    # ag_d20b_oth never names code 48's crop (red team F2, 2026-11-13).
    (['', 'COW PEAS'], [48], (48,), 1, 'text_not_for_code_48'),
    ([], [48], (48,), 1, 'no_text'),
    (['COWPEAS'], [36], (48,), 1, 'text_no_other_slot'),
    (['COWPEAS'], [48, 48], (48,), 1, 'text_multi_other_slot'),
    (['COWPEAS'], [48], (48, 48), 1, 'g_multi_other_on_plot'),
    (['COWPEAS'], [48], (48,), 2, 'd_not_unique'),
])
def test_the_d_text_is_taken_only_where_it_is_unambiguous(malawi, texts, slots, g_codes, d_rows, reason):
    g, d = _gd(texts, slots, g_codes, d_rows)
    text, why = malawi.module_d_other_crop_text(g, d, cropcode='crop_code')
    assert set(why) == {reason}
    assert text.notna().all() == (reason == 'single')
    assert list(text.index) == list(g.index)


def test_a_g_line_without_a_d_row_or_key_keeps_no_text(malawi):
    g, d = _gd(['COWPEAS'], [48])
    g2 = pd.concat([g, g.assign(hhid='h1'), g.assign(plotid=None)], ignore_index=True)
    text, why = malawi.module_d_other_crop_text(g2, d, cropcode='crop_code')
    assert list(why) == ['single', 'no_d_row', 'key_incomplete']
    assert text.notna().tolist() == [True, False, False]


@pytest.mark.parametrize('texts, expected', [
    (['COW PEAS'], LABEL), (['  cowpeas '], LABEL),
    (['NKHOBWE'], 'Other'), (['NSEULA'], 'Other'), (['MSEWULA'], 'Other'),
    (['COWPEAS(NSEULA)'], 'Other'),       # the IHS4 inference excludes 2019-20
    (['MUCUNA'], 'Other'), (['COW PEAS', 'CUCUMBER'], 'Other'),
])
def test_the_harvest_line_takes_the_d_text_label(malawi, texts, expected):
    g, d = _gd(texts, [48])
    malawi.attach_module_d_text(g, d, cropcode='crop_code')
    out = malawi._harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code', qty='q',
                                unit='unit', condition='cond', t='2019-20',
                                crop_text=malawi.D20_TEXT_COL, crop_text_reason=malawi.D20_REASON_COL)
    assert out['crop'].tolist() == [expected]
    assert out['production_obs'].tolist() == ['reported:G:48']
    assert out.attrs['crop_text_recovered'] == int(expected == LABEL)
    left = out.attrs['crop_text_left_other']
    assert sum(left.values()) == int(expected != LABEL)
    if len(texts) == 2:
        assert left == {'multi_text': 1}


KEY = 'Malawi::crop_production::cowpea-from-crop-text'
SEED_KEY = 'Malawi::plot_inputs::cowpea-from-crop-text'


@pytest.mark.parametrize('existing, add, expected', [
    (None, True, KEY), ('', True, KEY), (None, False, None),
    ('Malawi::crop_production::sale-basis-no-reference', True,
     'Malawi::crop_production::cowpea-from-crop-text+Malawi::crop_production::sale-basis-no-reference'),
    (KEY, True, KEY),                                      # never doubled
    ('Malawi::crop_production::sale-basis-unresolved', False,
     'Malawi::crop_production::sale-basis-unresolved'),
])
def test_the_key_joins_an_existing_one_in_sorted_order(malawi, existing, add, expected):
    out = malawi.union_derivation_key(pd.Series([existing], dtype='string'), [add], KEY)
    if expected is None:
        assert pd.isna(out[0])
    else:
        assert out[0] == expected


def test_the_relabelled_rows_carry_the_key_beside_a_ladder_key(malawi):
    """A single-plot cowpea line whose sale lands on the unknown wildcard carries both keys."""
    g, d = _gd(['COW PEAS'], [48])
    g['unit'], g['cond'] = 9, float('nan')              # an unanswered S/U: the wildcard
    malawi.attach_module_d_text(g, d, cropcode='crop_code')
    h = malawi._harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code', qty='q',
                              unit='unit', condition='cond', t='2019-20',
                              crop_text=malawi.D20_TEXT_COL, crop_text_reason=malawi.D20_REASON_COL)
    out = malawi.assemble_crop_production('2019-20', [h], _sale(malawi, [48]))
    assert out['Derivation'].tolist() == ['+'.join(sorted([KEY, malawi.SALE_BASIS_WILDCARD]))]
    plain = malawi.assemble_crop_production('2019-20', [_harvest(malawi, _g([48], ['MUCUNA']))], [])
    assert plain['Derivation'].isna().all()


def test_the_registry_names_the_rule_and_its_inputs(malawi):
    from lsms_library.derivations import derivation_records
    recs = derivation_records('Malawi')
    for key in (KEY, SEED_KEY):
        r = recs[key]
        assert tuple(r.waves) == malawi.CROP_TEXT_WAVES
        assert r.resolve('function').__name__ == 'derive_cowpea_from_crop_text'
        assert r.resolve('inputs').__name__ == 'inputs_cowpea_from_crop_text'
    assert set(malawi.CROP_TEXT_KEYS.values()) == {KEY, SEED_KEY}


def test_the_seed_line_takes_the_same_d_text_label(malawi):
    g, d = _gd(['COW PEAS'], [48])
    g['seed'], g['seed_u'] = 2.0, 2
    malawi.attach_module_d_text(g, d, cropcode='crop_code')
    out = malawi._seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code', qty='seed',
                             unit='seed_u', t='2019-20', crop_text=malawi.D20_TEXT_COL)
    assert out['crop'].tolist() == [LABEL]


@pytest.mark.parametrize('wave,column,code,text,expected', [
    ('2010-11', OWN, 48, ' msewula ', True),
    ('2010-11', OWN, 48, 'MSEWULA BEANS', False),
    ('2010-11', OWN, 46, 'MSEWULA', False),
    ('2010-11', 'ag_i0b_os', 48, 'MSEWULA', False),
    ('2010-11', 'ag_h0b_os', 48, 'MSEWULA', False),
    ('2016-17', OWN, 48, 'MSEWULA', False),
    (None, OWN, 48, 'MSEWULA', False),
])
def test_ihs3_inference_needs_own_g48(malawi, wave, column, code, text, expected):
    g = _g([code], [text]).rename(columns={'text': column})
    args = dict(hhid='hhid', plotkey='plotkey', cropcode='code', t=wave, crop_text=column)
    harvest = malawi._harvest_block(g, qty='q', unit='unit', **args)
    seed = malawi._seed_block(g, qty='seed', unit='seed_u', **args)
    for frame in (harvest, seed):
        assert bool(frame[malawi._CROP_TEXT_WITNESS].iloc[0]) is expected
        assert bool(frame['crop'].iloc[0] == LABEL) is expected


@pytest.mark.parametrize('wave,prefix,texts,slots,gcodes,drows,expected', [
    ('2016-17', 'cs-17-', [' cowpeas(nseula) '], [48], [48], 1, True),
    ('2016-17', 'cs-17-', [], [48], [48], 1, False),
    ('2016-17', '', ['COWPEAS(NSEULA)'], [48], [48], 1, False),
    ('2019-20', 'cs-17-', ['COWPEAS(NSEULA)'], [48], [48], 1, False),
    ('2016-17', 'cs-17-', ['NSEULA'], [48], [48], 1, False),
    ('2016-17', 'cs-17-', ['MSEWULA'], [48], [48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS (NSEULA)'], [48], [48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)', 'Other'], [48, 49], [48], 1, False),
    ('2016-17', 'cs-17-', ['', 'COWPEAS(NSEULA)'], [48], [48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)'], [49], [48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)'], [48], [49], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)'], [48, 48], [48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)'], [48], [48, 48], 1, False),
    ('2016-17', 'cs-17-', ['COWPEAS(NSEULA)'], [48], [48], 2, False),
])
def test_ihs4_inference_needs_one_xs_d20_match(
        malawi, wave, prefix, texts, slots, gcodes, drows, expected):
    g, d = _gd(texts, slots, gcodes, drows)
    for frame in (g, d):
        frame['hhid'] = prefix + frame['hhid']
    malawi.attach_module_d_text(g, d, cropcode='crop_code')
    args = dict(hhid='hhid', plotkey='plotkey', cropcode='crop_code',
                t=wave, crop_text=malawi.D20_TEXT_COL, qty='q', unit='unit')
    harvest = malawi._harvest_block(g, condition='cond', **args)
    seed = malawi._seed_block(g, **args)
    for frame in (harvest, seed):
        assert frame[malawi._CROP_TEXT_WITNESS].tolist() == [expected] * len(g)
        assert frame['crop'].eq(LABEL).fillna(False).tolist() == [expected] * len(g)
    assert harvest['production_obs'].tolist() == [f'reported:G:{c}' for c in gcodes]


def test_ihs4_compound_excludes_blanks_and_unprefixed_rows(malawi):
    g = _g([48, 48, 48, 48], ['COWPEAS(NSEULA)', None, 'COWPEAS(NSEULA)', 'COWPEAS'])
    g['hhid'] = ['cs-17-a', 'cs-17-b', 'panel-a', 'panel-b']
    g = g.rename(columns={'text': malawi.D20_TEXT_COL})
    labels, witness = malawi.derive_cowpea_from_crop_text(
        pd.Series(['Other'] * len(g)), g, 'code', malawi.D20_TEXT_COL,
        t='2016-17', hhid='hhid')
    assert labels.tolist() == [LABEL, 'Other', 'Other', LABEL]
    assert witness.tolist() == [True, False, False, True]


def _sale(malawi, codes):
    i_mod = pd.DataFrame({'hhid': ['h0'] * len(codes), 'code': codes, 'sold': [1] * len(codes),
                          'qs': [5.0] * len(codes), 'vs': [100.0] * len(codes),
                          'us': [9] * len(codes), 'cs': [3] * len(codes)})
    return [malawi._sale_block(i_mod, hhid='hhid', cropcode='code', sold_flag='sold', qty_sold='qs',
                               value_sold='vs', unit_sold='us', condition='cs')]


def _named_harvest(malawi, plots):
    """One household; ``plots`` maps a plot id to its single D text."""
    gs, ds = [], []
    for plot, text in plots.items():
        g, d = _gd([text], [48])
        g['plotid'], d['plotid'], g['plotkey'] = plot, plot, f'RG01_{plot}'
        g['unit'] = 9
        gs.append(g)
        ds.append(d)
    g, d = pd.concat(gs, ignore_index=True), pd.concat(ds, ignore_index=True)
    malawi.attach_module_d_text(g, d, cropcode='crop_code')
    return malawi._harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code', qty='q',
                                 unit='unit', condition='cond', t='2019-20',
                                 crop_text=malawi.D20_TEXT_COL, crop_text_reason=malawi.D20_REASON_COL)


def test_a_code_48_sale_moves_with_its_single_plot_line(malawi):
    """The attach keys on the code, so the sale lands on the relabelled line."""
    out = malawi.assemble_crop_production('2019-20', [_named_harvest(malawi, {'R01': 'COW PEAS'})],
                                          _sale(malawi, [48]))
    assert out.index.get_level_values('crop').tolist() == [LABEL]
    assert out['Value_sold'].tolist() == [100.0]


@pytest.mark.parametrize('plots, expected', [
    ({'R01': 'COW PEAS', 'R02': 'COW PEAS'}, LABEL),   # every code-48 line is cowpea
    ({'R01': 'COW PEAS', 'R02': 'MUCUNA'}, 'Other'),   # the household's lines disagree
])
def test_a_farm_level_code_48_sale_follows_the_households_lines(malawi, plots, expected):
    out = malawi.assemble_crop_production('2019-20', [_named_harvest(malawi, plots)], _sale(malawi, [48]))
    farm = out[out.index.get_level_values('plot_id') == malawi.FARM_LEVEL]
    assert farm.index.get_level_values('crop').tolist() == [expected]
    assert farm['Value_sold'].tolist() == [100.0]


def _same_label_codes(malawi, monkeypatch, codes):
    original = malawi._malawi_code_map

    def with_coded_cowpea(table):
        labels = original(table)
        if table == 'harmonize_crop':
            return {**labels, **dict.fromkeys(codes, LABEL)}
        return labels

    monkeypatch.setattr(malawi, '_malawi_code_map', with_coded_cowpea)


def test_native_cowpea_does_not_get_the_harvest_or_farm_text_key(malawi, monkeypatch):
    _same_label_codes(malawi, monkeypatch, [50])
    g = _g([48, 48, 50, 50], ['COWPEAS', 'COW PEAS', 'COWPEAS', None])
    g['hhid'] = 'h0'
    g['plotkey'] = ['R1', 'R2', 'R1', 'R2']
    h = _harvest(malawi, g, crop_text='text')
    out = malawi.assemble_crop_production('2010-11', [h], _sale(malawi, [48, 50]))
    assert out.index.get_level_values('crop').tolist() == [LABEL] * 6
    assert '_crop_from_text' not in out
    keyed = out['Derivation'].astype('string').str.contains(KEY, regex=False, na=False)
    assert set(out.loc[keyed, 'production_obs']) == {'reported:G:48', 'reported:I:48'}
    assert int(keyed.sum()) == 3
    farm = out.xs(malawi.FARM_LEVEL, level='plot_id')
    assert len(farm) == 2 and farm['Value_sold'].tolist() == [100.0, 100.0]


def test_same_label_mixed_proof_does_not_stamp_consolidated_harvest_or_farm(malawi, monkeypatch):
    _same_label_codes(malawi, monkeypatch, [48])
    g = _g([48, 48, 48], ['COWPEAS', None, 'COWPEAS'])
    g['hhid'] = 'h0'
    g['plotkey'] = ['R1', 'R1', 'R2']
    h = _harvest(malawi, g, crop_text='text')
    out = malawi.assemble_crop_production('2010-11', [h], _sale(malawi, [48]))
    keyed = out['Derivation'].astype('string').str.contains(KEY, regex=False, na=False)
    assert out.loc[keyed].index.get_level_values('plot_id').tolist() == ['R2']
    assert out.index.get_level_values('crop').tolist() == [LABEL] * 3
    assert out.xs('R1', level='plot_id')['Quantity'].tolist() == [20.0]
    assert out.xs(malawi.FARM_LEVEL, level='plot_id')['Value_sold'].tolist() == [100.0]


@pytest.mark.parametrize('native', [True, False])
def test_seed_key_uses_text_witness_without_rescuing_blank_payload(malawi, monkeypatch, native):
    _same_label_codes(malawi, monkeypatch, [50])
    g = _g([48, 50, 48], ['COWPEAS', 'COWPEAS', 'COW PEAS'])
    g.loc[2, 'seed'] = float('nan')
    identity = dict(source_ref='dvc:invented:hash', source_half='invented',
                    row_positions=[0, 1, 2]) if native else {}
    seed = malawi._seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='code',
                              qty='seed', unit='seed_u', crop_text='text', **identity)
    out = malawi.assemble_plot_inputs('2010-11', [seed])
    assert out.index.get_level_values('crop').tolist() == [LABEL] * 3
    assert '_crop_from_text' not in out
    assert out.xs('h0', level='i')['Derivation'].tolist() == [SEED_KEY]
    assert out.xs('h1', level='i')['Derivation'].isna().all()
    if native:
        # The native line is still all-NA so the ordinary finalizer can delete it.
        assert malawi.derive_seed_line_no_payload(out).sum() == 1
    else:
        # Older unresolved rows retain their existing legacy sum behavior.
        assert out.xs('h2', level='i')['Quantity'].isna().all()


@pytest.mark.parametrize('cached', [True, False])
def test_the_restricted_d_reader_uses_held_bytes_and_cleans_up(malawi, tmp_path, monkeypatch, cached):
    """2016-17 XS Module D: the held blob, else DVCFS; only the columns the file carries."""
    import contextlib
    import io
    from pathlib import Path
    from types import SimpleNamespace
    import pyreadstat
    from lsms_library import local_tools
    payload = b'invented source bytes, including \xff'
    blob = tmp_path / 'blob'
    blob.write_bytes(payload)
    countries = tmp_path / 'countries'
    target = countries / 'Malawi/2016-17/Data/Cross_Sectional/ag_mod_d.dta'
    target.parent.mkdir(parents=True)
    calls, temps = [], []
    monkeypatch.setattr(local_tools, '_ensure_dvc_pulled', lambda p: calls.append(('ensure', p)))
    monkeypatch.setattr(local_tools, '_dvc_cache_path', lambda p: blob if cached else None)
    monkeypatch.setattr(local_tools, '_COUNTRIES_DIR', countries)
    monkeypatch.setattr(local_tools, '_dvc_working_directory', lambda _: contextlib.nullcontext())

    def dvc_open(rel):
        assert not cached, 'a held blob must not construct the DVC index'
        calls.append(('dvc', rel))
        return io.BytesIO(payload)

    monkeypatch.setattr(local_tools, 'DVCFS', SimpleNamespace(open=dvc_open))
    frame = pd.DataFrame({'case_id': [1]})

    def read_dta(path, **kwargs):
        temps.append(Path(path))
        assert Path(path).read_bytes() == payload
        if kwargs.get('metadataonly'):
            return None, SimpleNamespace(column_names=['case_id', 'gardenid', 'ag_d20_oth'])
        assert kwargs == {'usecols': ['case_id', 'ag_d20_oth'], 'apply_value_formats': False}
        return frame, None

    monkeypatch.setattr(pyreadstat, 'read_dta', read_dta)
    out = malawi.read_module_d_columns(target, ['case_id', 'ag_d20_oth', 'ag_d20b_oth'])
    assert out is frame
    assert [c[0] for c in calls] == ['ensure'] + ([] if cached else ['dvc'])
    if not cached:
        assert calls[-1][1] == 'Malawi/2016-17/Data/Cross_Sectional/ag_mod_d.dta'
    assert temps and not any(t.exists() for t in temps)


def test_raw_sale_lines_take_the_label_their_household_agrees_on(malawi):
    harv = pd.DataFrame({'i': ['h0', 'h1', 'h1', 'h2'], '_crop_code': [48, 48, 48, 12],
                         'crop': [LABEL, LABEL, 'Other', 'Groundnut']})
    lines = pd.DataFrame({'i': ['h0', 'h1', 'h2', 'h3', 'h0'], '_crop_code': [48, 48, 12, 48, 12],
                          'crop': ['Other', 'Other', 'Groundnut', 'Other', 'Groundnut']})
    out = malawi.household_crop_labels(lines, harv)
    assert out.tolist() == [LABEL, 'Other', 'Groundnut', 'Other', 'Groundnut']


# --- source-gated: oracles reading Modules G and D directly -----------------

#: 2010-11 own G48 text (decisions 2026-11-04, 2026-12-01, 2026-12-27).
OWN_G_LINES = {'COWPEAS': 157, 'NSEULA': 77, 'MSEWULA': 8}


def _g_lines():
    from lsms_library.local_tools import format_id, get_dataframe
    g = get_dataframe(str(MALAWI / '2010-11/Data/Full_Sample/Agriculture/ag_mod_g.dta'),
                      convert_categoricals=False)
    g = g[~g.duplicated(keep='first')]
    code = pd.to_numeric(g['ag_g0d'], errors='coerce')
    text = g['ag_g0d_os'].astype('string').str.strip().str.upper()
    is48 = code.eq(48).fillna(False)
    lines = g[is48 & text.isin(list(OWN_G_LINES)).fillna(False)].copy()
    lines['i'] = lines['case_id'].apply(format_id).astype(str)
    lines['_text'] = text[lines.index]
    # Each NSEULA or MSEWULA line is the only code-48 line of its plot,
    # so its relabel shares no served key with a COWPEAS or another 'Other' line.
    plots = g[is48].assign(_i=g['case_id'].apply(format_id), _p=g['ag_g0b'].apply(format_id))
    shared = plots.duplicated(['_i', '_p'], keep=False)
    assert not (shared & text[plots.index].isin(['NSEULA', 'MSEWULA'])).any()
    return lines


#: The later halves, as the wave scripts read them: (G, D, household id, prefix).
LATER = {'2016-17': [('Cross_Sectional/ag_mod_g.dta', 'Cross_Sectional/ag_mod_d.dta', 'case_id', 'cs-17-'),
                     ('Panel/ag_mod_g_16.dta', 'Panel/ag_mod_d_16.dta', 'y3_hhid', '')],
         '2019-20': [('Cross_Sectional/ag_mod_g.dta', 'Cross_Sectional/ag_mod_d.dta', 'case_id', 'cs-19-'),
                     ('Panel/ag_mod_g_19.dta', 'Panel/ag_mod_d_19.dta', 'y4_hhid', '')]}
#: The 2026-12-27 decision adds one 2016-17 XS match to the original 238.
LATER_LINES = {'2016-17': 238 + 1 + 64, '2019-20': 584 + 113}


def _later_lines(wave, malawi):
    """An independent oracle: the code-48 G lines whose plot has ONE D row, ONE text
    in ag_d20_oth, ONE D code-48 slot and ONE G code-48 line."""
    import json
    from lsms_library.local_tools import format_id, get_dataframe
    # The served `i` is the wave's raw id walked once through its own map (GH #1245).
    walk = json.loads((MALAWI / '_' / 'updated_ids.json').read_text()).get(wave, {})
    out = []
    for gfile, dfile, hh, prefix in LATER[wave]:
        g = get_dataframe(str(MALAWI / wave / 'Data' / gfile), convert_categoricals=False)
        dpath = MALAWI / wave / 'Data' / dfile
        if wave == '2016-17' and dfile.startswith('Cross'):
            d = malawi.read_module_d_columns(dpath, [hh, 'gardenid', 'plotid', 'ag_d20a', 'ag_d20b',
                                                     'ag_d20c', 'ag_d20d', 'ag_d20e', 'ag_d20_oth'])
        else:
            d = get_dataframe(str(dpath), convert_categoricals=False)
        for df in (g, d):
            df['_k'] = (prefix + df[hh].apply(format_id) + '|' + df['gardenid'].apply(format_id)
                        + '|' + df['plotid'].apply(format_id))
        texts = [c for c in ('ag_d20_oth', 'ag_d20b_oth') if c in d.columns]
        t = d[texts].apply(lambda s: s.astype('string').str.strip().replace('', pd.NA))
        n48 = sum(pd.to_numeric(d[c], errors='coerce').eq(48).astype(int) for c in
                  ('ag_d20a', 'ag_d20b', 'ag_d20c', 'ag_d20d', 'ag_d20e'))
        ok = (t.notna().sum(axis=1) == 1) & (n48 == 1)
        word = t['ag_d20_oth'].str.upper()
        once = ~d['_k'].duplicated(keep=False)
        accept = word.isin(['COWPEAS', 'COW PEAS'])
        if wave == '2016-17' and dfile.startswith('Cross_Sectional/'):
            accept |= word.eq('COWPEAS(NSEULA)').fillna(False)
        cow = set(d.loc[ok & once & accept, '_k'])
        g48 = g[pd.to_numeric(g['crop_code'], errors='coerce').eq(48).fillna(False)]
        g48 = g48[~g48['_k'].duplicated(keep=False)]
        lines = g48[g48['_k'].isin(cow)].copy()
        lines['i'] = lines['_k'].str.split('|').str[0].map(lambda x: walk.get(x, x))
        lines['plot_id'] = lines['gardenid'].apply(format_id) + '_' + lines['plotid'].apply(format_id)
        out.append(lines)
    return pd.concat(out, ignore_index=True)


@pytest.mark.requires_s3
def test_the_served_rows_are_the_source_lines(malawi):
    from lsms_library.country import Country
    lines = _g_lines()
    assert lines['_text'].value_counts().to_dict() == OWN_G_LINES
    cp = Country('Malawi').crop_production()
    historical = cp.index.get_level_values('t').isin(WAVES)
    named = cp[historical & (cp.index.get_level_values('crop') == LABEL)]
    # GH #1457's Farm-level sale rows take the household's label too; they are no harvest line.
    named = named[named.index.get_level_values('plot_id') != 'Farm-level']
    assert set(named.index.get_level_values('t')) == {'2010-11', '2016-17', '2019-20'}
    assert set(named.index.get_level_values('production_obs')) == {'reported:G:48'}
    early = named.xs('2010-11', level='t')
    assert len(early) == len(lines)
    assert sorted(set(early.index.get_level_values('i').astype(str))) == sorted(set(lines['i']))
    assert float(pd.to_numeric(early['Quantity'], errors='coerce').sum()) == pytest.approx(
        float(pd.to_numeric(lines['ag_g13a'], errors='coerce').sum()))
    for wave, n in LATER_LINES.items():
        oracle = _later_lines(wave, malawi)
        assert len(oracle) == n, wave
        served = named.xs(wave, level='t')
        keys = set(zip(served.index.get_level_values('i').astype(str),
                       served.index.get_level_values('plot_id').astype(str)))
        assert keys == set(zip(oracle['i'], oracle['plot_id'])), wave
        assert float(pd.to_numeric(served['Quantity'], errors='coerce').sum()) == pytest.approx(
            float(pd.to_numeric(oracle['ag_g13a'], errors='coerce').sum())), wave
    assert 'Cowpea (Khobwe)' not in set(cp.xs('2013-14', level='t').index.get_level_values('crop'))


@pytest.mark.requires_s3
def test_seed_rows_carry_the_same_label(malawi):
    from lsms_library.country import Country
    lines = _g_lines()
    pi = Country('Malawi').plot_inputs().reset_index()
    named = pi[pi['crop'].astype(str).eq(LABEL)]
    assert set(named['t'].astype(str)) == TEXT_WAVES | {MODERN_WAVE}
    # The same display label is now also a native code-50 label. It needs no
    # G/D text witness on either a plot seed row or an H acquisition component.
    modern = named[named['t'].astype(str).eq(MODERN_WAVE)]
    assert modern['input'].astype(str).eq('Seed').all()
    modern_keys = modern['Derivation'].astype('string').str.split('+')
    assert not modern_keys.map(lambda ks: isinstance(ks, list) and SEED_KEY in ks).any()
    assert set(named.loc[named['plot_id'].astype(str).ne('Farm-level'), 'input'].astype(str)) == {'Seed'}
    assert set(named.loc[named['t'].astype(str).eq('2010-11'), 'i'].astype(str)) <= set(lines['i'])
    for wave in LATER_LINES:
        oracle = _later_lines(wave, malawi)
        seeds = named[named['t'].astype(str).eq(wave)]
        assert set(zip(seeds['i'].astype(str), seeds['plot_id'].astype(str))) \
            <= set(zip(oracle['i'], oracle['plot_id'])), wave


@pytest.mark.requires_s3
def test_the_label_joins_food_acquired_in_every_wave():
    from lsms_library.country import Country
    fa = Country('Malawi').food_acquired().reset_index()
    waves = set(fa.loc[fa['j'].astype(str).eq(LABEL), 't'].astype(str))
    assert waves == set(fa['t'].astype(str))
    # Six food waves since 2024-25 was wired (GH #1275, PR #1604).
    assert len(waves) == 6


@pytest.mark.requires_s3
@pytest.mark.parametrize('table, key', [('crop_production', KEY), ('plot_inputs', SEED_KEY)])
def test_every_relabelled_row_carries_the_key_and_joins_its_inputs(table, key):
    """Ruling 2026-11-13, "Register all waves": check the shipped provenance
    against its D (or own G) text and retain any existing derivation keys."""
    from lsms_library.country import Country
    malawi = Country('Malawi')
    served = getattr(malawi, table)().reset_index()
    keys = served['Derivation'].astype('string').str.split('+')
    keyed = keys.map(lambda ks: isinstance(ks, list) and key in ks).to_numpy(dtype=bool)
    wave = served['t'].astype(str)
    cowpea = served['crop'].astype(str).eq(LABEL)
    # Only the historical label is an oracle for the text match. Include
    # 2013-14 in that check so an unexpected historical label cannot pass.
    expected = cowpea & wave.isin(WAVES)
    if table == 'plot_inputs':
        expected &= served['input'].astype(str).eq('Seed')
        assert (cowpea & wave.eq(MODERN_WAVE)).any()
    # Compare on the full frame: the historical positives must carry the
    # key and modern coded cowpea (and all other negatives) must not.
    assert (keyed == expected.to_numpy(dtype=bool)).all()
    assert set(wave[keyed]) == TEXT_WAVES
    for wave, rows in served[keyed].groupby(served.loc[keyed, 't'].astype(str)):
        inputs = malawi.derivation_inputs(key, wave=wave)
        assert list(inputs.index.names) == ['t', 'i', 'crop']
        flat = inputs.reset_index()
        assert not flat.duplicated(['i', 'crop', 'plot_id']).any(), wave
        have = set(zip(flat['i'].astype(str), flat['crop'].astype(str)))
        assert set(zip(rows['i'].astype(str), rows['crop'].astype(str))) <= have, wave
        # a plot row joins its own line, not only its household's (Farm-level sales
        # follow the household's lines, so they join on (t, i, crop) alone)
        plots = rows[rows['plot_id'].astype(str).ne('Farm-level')]
        lines = set(zip(flat['i'].astype(str), flat['crop'].astype(str), flat['plot_id'].astype(str)))
        assert set(zip(plots['i'].astype(str), plots['crop'].astype(str),
                       plots['plot_id'].astype(str))) <= lines, wave
        if wave in ('2010-11', '2016-17'):
            field, token, expected = (('ag_g0d_os', 'MSEWULA', 8) if wave == '2010-11'
                                      else ('ag_d20_oth', 'COWPEAS(NSEULA)', 1))
            selected = flat[field].astype('string').str.strip().str.upper().eq(token)
            source = 'ag_g13a' if table == 'crop_production' else 'ag_g04a'
            keys = ['i', 'plot_id', 'crop']
            targets = flat.loc[selected, [*keys, source]]
            assert len(targets) == expected
            matched = targets.merge(plots[[*keys, 'Quantity']], on=keys, how='left')
            assert len(matched) == expected
            assert int(matched['Quantity'].gt(0).sum()) == expected
            assert int(matched['Quantity'].eq(matched[source]).sum()) == expected
        if wave != '2010-11':
            text = inputs['ag_d20_oth'].astype('string').str.strip().str.upper()
            compound = text.eq('COWPEAS(NSEULA)').fillna(False)
            assert int(compound.sum()) == int(wave == '2016-17')
            xs = inputs['d_source'].eq('Data/Cross_Sectional/ag_mod_d.dta').fillna(False)
            assert (text.isin(['COWPEAS', 'COW PEAS']) | (compound & xs)).all(), wave


@pytest.mark.requires_s3
def test_modern_native_cowpea_does_not_carry_the_text_key():
    from lsms_library.country import Country
    served = Country('Malawi').crop_production().reset_index()
    modern = served[served['t'].astype(str).eq('2024-25')]
    origin = modern['production_obs'].astype(str)
    assert origin.eq('reported:G:50').any()
    native = origin.isin({'reported:G:50', 'reported:I:50'})
    assert modern['crop'].astype(str).eq(LABEL).tolist() == native.tolist()
    keys = modern.loc[native, 'Derivation'].astype('string').str.split('+')
    assert not keys.map(lambda ks: isinstance(ks, list) and KEY in ks).any()
