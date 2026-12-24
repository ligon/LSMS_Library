"""food_consumed (issue 2352): what Nigerian households ate in seven days, by source.

Synthetic: each wave's hook on hand-built lines.  Config: the declarations.
Data-gated (``requires_s3``): every served row against the released file."""
import os
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.country import Country
from lsms_library.local_tools import _collect_file_paths_from_block, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import S_VALUES
from lsms_library.yaml_utils import load_yaml

NGA = countries_root() / 'Nigeria'
ROUNDS = {'2012Q3': '2012-13', '2013Q1': '2012-13', '2015Q3': '2015-16', '2016Q1': '2015-16', '2018Q3': '2018-19',
          '2019Q1': '2018-19', '2023Q3': '2023-24', '2024Q1': '2023-24'}
SOURCES = ['purchased', 'produced', 'inkind']
KEY = 'Nigeria::food_consumed::w3-no-source-stated'
GUIDE = Path(__file__).resolve().parents[1] / 'docs' / 'guide' / 'food-consumed.md'
#: Counted on the raw files: rows by source, foods eaten, rows without kilograms.
COUNTS = {'2012Q3': ([56775, 9337, 3207], 69313, 635),
          '2013Q1': ([63659, 9816, 3807], 77153, 732),
          '2015Q3': ([70307, 10566, 4587], 85167, 1589),
          '2018Q3': ([76779, 11912, 6577], 94609, 1796),
          '2023Q3': ([70031, 10579, 5808], 85958, 277),
          '2016Q1': ([67930, 8968, 4321], 80711, 1175),
          '2019Q1': ([75919, 12703, 7206], 95400, 424),
          '2024Q1': ([63590, 11133, 6417], 80702, 212)}
#: Wave 3 foods whose sources do not add up to the stated total: (household, item code).
NO_SOURCE = [('130008', '42'), ('360054', '28'), ('90109', '75')]
SHORT = [('10042', '52'), ('320007', '146'), ('320007', '51'), ('320007', '72')]
#: 2015Q3 foods with no source, by household; and the one line the file lacks.
NO_SOURCE_2015Q3 = {
    '40165': 27, '90008': 20, '60058': 13, '60017': 11, '60046': 10, '60024': 8, '60057': 8,
    '90058': 7, '60070': 5, '90119': 5, '240158': 4, '80003': 3, '320007': 3, '30020': 1,
    '90098': 1, '180118': 1, '190191': 1, '240120': 1}
#: 2012Q3: 999 is a missing-value code on nine lines.
CODED_999 = {'purchased': [('30081', '151'), ('30110', '151'), ('70114', '140'), ('90057', '72'),
                           ('310058', '74')],
             'produced': [('90057', '77'), ('90062', '60')],
             'inkind': [('70119', '103'), ('300026', '94')]}
#: 2012Q3 households with more than five foods without a source, and those with no row for it.
NO_SOURCE_2012Q3 = {'350070': 16, '350078': 13, '350056': 11, '170002': 9, '150077': 9,
                    '350099': 9, '150079': 6, '80035': 6, '350119': 6}
NO_ROW_2012Q3 = {'170002', '350056', '350070', '350078', '350099'}
#: 2013Q1: foods with no source, and the listed foods with no Yes or No.
NO_SOURCE_2013Q1 = [
    ('100027', '83'), ('100096', '83'), ('100098', '83'), ('100129', '145'), ('120017', '142'),
    ('150059', '83'), ('180082', '84'), ('190009', '75'), ('190071', '77'), ('190100', '43'),
    ('190192', '14'), ('240148', '19'), ('260065', '52'), ('270046', '32'), ('280089', '72'),
    ('280104', '43'), ('300102', '110'), ('300120', '72'), ('300124', '130'), ('310006', '42'),
    ('50130', '155'), ('80044', '78')]
#: The visits with either: foods without a source, or without an answer.
NO_SOURCE_KEYS = ('2012Q3', '2013Q1', '2015Q3', '2016Q1')
NOT_RECORDED = 'Nigeria::food_consumed::answer-not-recorded'
NO_LINE = {'2012Q3': {'40079': 1, '60010': 1, '60039': 4}, '2015Q3': {'190071': 1}, '2013Q1': {
    '30005': 1, '30075': 1, '40036': 1, '40130': 2, '100075': 1, '100077': 1, '100078': 1,
    '100092': 1, '100093': 1, '100094': 1, '100112': 1, '120047': 1, '120072': 1, '120079': 7,
    '140100': 4, '140114': 1, '140122': 16, '160122': 2, '190003': 1, '190082': 1, '240075': 4,
    '240083': 1, '240125': 9, '300101': 1, '300226': 1, '310002': 6, '350098': 1, '370015': 1}}
pytestmark = pytest.mark.filterwarnings('ignore')
NA = np.nan


def _hook(t):
    return ll.Country('Nigeria')[t].formatting_functions['food_consumed']


def _block(t):
    return load_yaml(NGA / ROUNDS[t] / '_' / 'data_info.yml')['food_consumed']


def _source(t):
    """(file, {column: variable}) of one visit, its own names over the block's."""
    block = _block(t)
    for entry in block['file']:
        (file, own), = entry.items()
        if own['t'] == t:
            return file, block['myvars'] | {k: v for k, v in own.items() if k != 't'}
    raise KeyError(t)


def _lines(rows, t='2019Q1'):
    """Lines of a W4 or W5 file: gate, three sources, unit, size, factor, other text."""
    frame = pd.DataFrame(rows, columns=['j', 'Q1', *SOURCES, 'Unit', 'Size', 'Factor', 'Other'])
    return frame.assign(t=t, i='h').set_index(['t', 'i', 'j'])


@pytest.mark.parametrize('t', ['2018Q3', '2019Q1', '2023Q3', '2024Q1'])
def test_one_row_per_source_with_an_amount(t):
    out = _hook(t)(_lines([
        ('10', 1, 2.0, 1.0, 0.5, 20, 0, 0.75, None),
        ('11', 1, 0.0, 3.0, NA, 1, NA, 1.0, None),
        ('13', 2, NA, NA, NA, NA, NA, NA, None)], t))
    assert list(out.index.names) == ['t', 'i', 'j', 'u', 's']
    assert list(out.columns) == ['Quantity', 'KgFactor', 'KgFactorSource', 'Quantity_kg',
                                 'RecallWindow']
    first = out.xs('small congo', level='u')
    assert first['Quantity'].droplevel(['t', 'i', 'j']).to_dict() == {
        'purchased': 2.0, 'produced': 1.0, 'inkind': 0.5}
    assert first['Quantity_kg'].tolist() == (first['Quantity'] * 0.75).tolist()
    second = out.xs('Kg', level='u')
    assert second.index.get_level_values('s').tolist() == ['produced']
    assert len(out) == 4 and set(out['KgFactorSource']) == {'food-file'}
    assert set(out['RecallWindow']) == {'7 days'}


@pytest.mark.parametrize('t', ['2023Q3', '2024Q1'])
def test_an_unusable_unit_is_unknown_and_a_contradicted_gram_has_no_kilograms(t):
    out = _hook(t)(_lines([
        ('10', 1, 1.0, 0, 0, NA, NA, NA, None),
        ('11', 1, 500.0, 0, 0, 2, NA, 1.0, None),
        ('13', 1, 500.0, 0, 0, 2, NA, 0.001, None),
        ('14', 1, 3.0, 0, 0, 240, 24, 0.75, None)], t)).reset_index()
    assert sorted(out['u']) == ['Bottle/Can (75 cl)', 'Unknown', 'Unknown', 'g']
    assert sorted(out['Quantity_kg'].fillna(-1)) == [-1, -1, 0.5, 2.25]
    assert out.loc[out['Quantity_kg'].isna(), 'KgFactor'].dropna().tolist() == [1.0]


@pytest.mark.parametrize('t', ['2015Q3', '2016Q1'])
def test_wave_3_reads_each_sources_own_unit_and_the_release_table(monkeypatch, t):
    zones = ['conv_NC_1', 'conv_NE_2', 'conv_NW_3', 'conv_SE_4', 'conv_SS_5', 'conv_SW_6']
    small = {'item_cd': 10, 'unit_cd': 20, 'unit_other': '', 'note': '',
             **dict(zip(zones, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]))}
    gram = small | {'unit_cd': 2} | dict.fromkeys(zones, 0.001)
    table = pd.DataFrame([small, gram])
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda fn, **kw: {
        'food_conv_w3.dta': table}[Path(fn).name])
    row = dict.fromkeys(_source(t)[1], NA) | {'Q1': 1, 'purchased': 2.0, 'purchased_Unit': 20,
                                      'produced': 500.0, 'produced_Unit': 2, 'inkind': 1.0,
                                      'Zone': 3}
    frame = pd.DataFrame([row]).assign(t=t, i='h', j='10').set_index(['t', 'i', 'j'])
    out = _hook(t)(frame).reset_index().set_index('s')
    assert out['u'].to_dict() == {'purchased': 'small congo', 'produced': 'g', 'inkind': 'Unknown'}
    assert out['Quantity_kg'].fillna(-1).to_dict() == {'purchased': 6.0, 'produced': 0.5, 'inkind': -1}
    assert out['KgFactorSource'].fillna('').to_dict() == {
        'purchased': 'conversion-table', 'produced': 'conversion-table', 'inkind': ''}
    # A litre of this food is not in the table, so it has no released factor.
    litre = _hook(t)(frame.assign(produced_Unit=3)).reset_index().set_index('s').loc['produced']
    assert litre['u'] == 'l' and pd.isna(litre['Quantity_kg']) and pd.isna(litre['KgFactorSource'])


@pytest.mark.parametrize('t, file, unit', [('2012Q3', 'food_conv_w2pp.csv', 's7bq2b'),
                                           ('2013Q1', 'food_conv_w2ph.csv', 'nsu_cd')])
def test_wave_2_reads_each_sources_own_unit_and_says_where_the_factor_is_from(monkeypatch, t, file, unit):
    table = pd.DataFrame([(10, 5, 1200.0, 1), (72, 5, 100.0, 0), (50, 5, 127.2, 0), (113, 12, 15.0, 1)],
                         columns=['item_cd', unit, 'conv', 'g_cl'])
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda fn, **kw: {
        file: table}[Path(fn).name])
    rows = pd.DataFrame([dict.fromkeys(_source(t)[1], NA) | {'j': j, 'Q1': 1} | cells for j, cells in {
        '10': {'purchased': 2.0, 'purchased_Unit': 5, 'produced': 500.0, 'produced_Unit': 2, 'inkind': 1.0},
        '72': {'produced': 3.0, 'produced_Unit': 5}, '50': {'inkind': 1.0, 'inkind_Unit': 5},
        '113': {'purchased': 2.0, 'purchased_Unit': 12, 'inkind': 1.0, 'inkind_Unit': 5}}.items()])
    out = _hook(t)(rows.assign(t=t, i='h').set_index(['t', 'i', 'j']))
    out = out.reset_index().set_index(['j', 's'])
    got = {(j, s): (r['u'], None if pd.isna(r['Quantity_kg']) else round(float(r['Quantity_kg']), 6),
                    None if pd.isna(r['KgFactorSource']) else r['KgFactorSource'])
           for (j, s), r in out.iterrows()}
    assert got == {
        ('Guinea corn/sorghum', 'purchased'): ('mudu', 2.4, 'conversion-table'),
        ('Guinea corn/sorghum', 'produced'): ('g', 0.5, 'metric-unit'),
        ('Guinea corn/sorghum', 'inkind'): ('Unknown', None, None),
        # Flagged centilitres and read as grams; flagged grams and read as centilitres.
        ('Onions', 'produced'): ('mudu', 0.3, 'conversion-table-rescaled'),
        ('Palm oil', 'inkind'): ('mudu', 1.272, 'conversion-table'),
        ('Milk tinned (unsweetened)', 'purchased'): ('milk cup', 0.3, 'conversion-table-rescaled'),
        ('Milk tinned (unsweetened)', 'inkind'): ('mudu', None, None)}


GOOD = (NA, NA, NA, 1, NA, 1.0, None)


@pytest.mark.parametrize('t', ['2018Q3', '2019Q1', '2023Q3', '2024Q1'])
@pytest.mark.parametrize('what,rows', [
    ('no Yes or No', [('10', NA, *GOOD)]), ('no Yes or No', [('10', 3, *GOOD)]),
    ('do not answer Yes', [('10', 2, 1.0, *GOOD[1:])]),
    ('negative', [('10', 1, 1.0, -1.0, *GOOD[2:])]),
    ('not finite', [('10', 1, 1.0, np.inf, *GOOD[2:])]),
    ('no amount from any source', [('10', 1, 0.0, *GOOD[1:])]),
    ('repeated', [('10', 1, 1.0, *GOOD[1:]), ('10', 2, *GOOD)]),
    ('blank', [(None, 2, *GOOD)])])
def test_a_line_that_would_make_a_missing_row_ambiguous_is_refused(what, rows, t):
    with pytest.raises(Exception, match=what) as caught:
        _hook(t)(_lines(rows, t))
    assert type(caught.value).__name__ == 'NigeriaFoodConsumedError'
    assert not isinstance(caught.value, (KeyError, ValueError, RuntimeError))


@pytest.mark.parametrize('t, refused', [('2019Q1', True), ('2016Q1', True),
                                        ('2013Q1', False), ('2012Q3', False)])
def test_a_food_without_a_line_is_refused_where_it_is_not_registered(monkeypatch, t, refused):
    empty = dict.fromkeys(_source(t)[1], NA) | {'Q1': 2}
    rows = pd.DataFrame([{'i': 'a', 'j': '10'} | empty, {'i': 'a', 'j': '13'} | empty,
                         {'i': 'b', 'j': '10'} | empty]).assign(t=t).set_index(['t', 'i', 'j'])
    hook = _hook(t)             # puts the country's directory on sys.path
    monkeypatch.setattr('nigeria_food_consumed._source', lambda *a: pd.DataFrame(
        columns=['t', 'i', 'j', 'u', 's']))
    if refused:
        with pytest.raises(Exception, match='without a line for every food'):
            hook(rows)
    else:
        assert hook(rows).empty
        # A blank answer is allowed at this visit, but not beside an amount.
        for amount in (NA, 1.0):
            blank = rows.assign(Q1=[NA, 2, 2], purchased=[amount, NA, NA])
            if amount is NA:
                assert hook(blank).empty
            else:
                with pytest.raises(Exception, match='1 lines record an amount and do not answer'):
                    hook(blank)


def test_one_named_line_has_an_amount_and_no_answer(monkeypatch):
    def line(i='310028', j='10', q1=NA, t='2012Q3'):
        row = dict.fromkeys(_source(t)[1], NA) | {'t': t, 'i': i, 'j': j, 'Q1': q1, 'purchased': 5.0}
        return pd.DataFrame([row]).set_index(['t', 'i', 'j'])

    hook = _hook('2012Q3')
    monkeypatch.setattr('nigeria_food_consumed._source', lambda t, s, flat: flat.assign(
        t=t, u='mudu', s=s)[['t', 'i', 'j', 'u', 's', s]].dropna())
    assert hook(line())['purchased'].dropna().tolist() == [5.0]
    for other in (line(i='310029'), line(j='11'), line(q1=2), line(t='2013Q1')):
        with pytest.raises(Exception, match='1 lines record an amount and do not answer'):
            hook(other)


@pytest.mark.parametrize('key, visits', [
    ('w2-no-source-stated', ['2012Q3', '2013Q1']), ('w3-no-source-stated', ['2015Q3', '2016Q1']),
    ('answer-not-recorded', ['2012Q3', '2013Q1', '2015Q3'])])
def test_a_key_refuses_a_visit_that_is_not_its_own(key, visits):
    nga = ll.Country('Nigeria', preload_panel_ids=False)
    own = {*visits, *(ROUNDS[t] for t in visits)}
    for wave in {*nga.waves, *ROUNDS.values(), '2010-11'} - own:
        with pytest.raises(ValueError, match=f"{key} is about {', '.join(visits)}, not '{wave}'"):
            nga.derivation_inputs(f'Nigeria::food_consumed::{key}', wave=wave)


def test_declarations():
    declared = {path.parent.parent.name for path in NGA.glob('*/_/data_info.yml')
                if 'food_consumed' in load_yaml(path)}
    assert declared == set(ROUNDS.values())
    # The amounts eaten.  Not the purchase: W2 and W3 q3, W4 q9, W5 q7.  Each visit reads one file.
    read = {t: [_source(t)[1][s] for s in SOURCES] for t in ROUNDS}
    assert read == {'2012Q3': ['s7bq5a', 's7bq6a', 's7bq7a'],
                    '2013Q1': ['s10bq5a', 's10bq6a', 's10bq7a'],
                    '2015Q3': ['s7bq5a', 's7bq6a', 's7bq7a'],
                    '2016Q1': ['s10bq5a', 's10bq6a', 's10bq7a'],
                    '2018Q3': ['s7bq5a', 's7bq6a', 's7bq7a'],
                    '2019Q1': ['s10bq5a', 's10bq6a', 's10bq7a'],
                    '2023Q3': ['s6bq3', 's6bq4', 's6bq5'],
                    '2024Q1': ['s5bq3', 's5bq4', 's5bq5']}
    # Two files share a block, and a variable a file lacks would be read as blank.  So every
    # visit names its own: one section, and units of the eaten amounts.
    asked = {t: {re.match(r's(\d+b)q(\d+)', v).groups() for k, v in _source(t)[1].items()
                 if k not in [*SOURCES, 'Q1', 'Zone']} for t in ROUNDS}
    assert asked == {'2012Q3': {('7b', '5'), ('7b', '6'), ('7b', '7')},
                     '2013Q1': {('10b', '5'), ('10b', '6'), ('10b', '7')},
                     '2015Q3': {('7b', '5'), ('7b', '6'), ('7b', '7')},
                     '2016Q1': {('10b', '5'), ('10b', '6'), ('10b', '7')},
                     '2018Q3': {('7b', '2')}, '2019Q1': {('10b', '2')},
                     '2023Q3': {('6b', '2')}, '2024Q1': {('5b', '2')}}
    # The wave 3 factor table is part of that wave's cache hash, and so are both files.
    paths = set(_collect_file_paths_from_block(_block('2016Q1')))
    assert {'food_conv_w3.dta', 'sect10b_harvestw3.csv', 'sect7b_plantingw3.csv'} <= paths
    assert {'food_conv_w2ph.csv', 'food_conv_w2pp.csv', 'sect10b_harvestw2.csv',
            'sect7b_plantingw2.csv'} <= set(_collect_file_paths_from_block(_block('2013Q1')))


def test_it_has_the_layout_of_food_acquired():
    info = load_yaml(countries_root().parent / 'data_info.yml')
    index = info['Index Info']['index_info']
    assert index['food_consumed'] == index['food_acquired']
    assert set(SOURCES) <= set(S_VALUES)
    assert {'Expenditure', 'Price'}.isdisjoint(info['Columns']['food_consumed'])


@pytest.mark.parametrize('table', ['food_expenditures', 'food_quantities', 'food_prices'])
def test_the_derived_food_tables_read_food_acquired_only(monkeypatch, table):
    class Stop(Exception):
        pass

    asked = []

    def record(self, waves, name, *args, **kwargs):
        asked.append(name)
        raise Stop

    monkeypatch.setattr(Country, '_aggregate_wave_data', record)
    with pytest.raises(Stop):
        getattr(ll.Country('Nigeria'), table)(waves=['2024Q1'])
    assert asked == ['food_acquired']


@pytest.fixture(scope='module')
def nga():
    return ll.Country('Nigeria')


@pytest.fixture(scope='module')
def served(nga):
    return nga.food_consumed()


def _numbers(column):
    return pd.to_numeric(column, errors='coerce').astype(float)


@pytest.fixture(scope='module')
def released(nga):
    """{visit: the released lines, on the served household ids and food names}."""
    out = {}
    for t, folder in ROUNDS.items():
        file, names = _source(t)
        raw = get_dataframe(str(NGA / folder / 'Data' / file),
                            convert_categoricals=False, missing_codes=False)
        assert set(names.values()) <= set(raw.columns)
        labels = _labels(nga, t)
        total = names['Q1'].replace('q1', 'q2a')
        lines = pd.DataFrame({'i': raw['hhid'].astype(int).astype(str),
                              'Code': raw['item_cd'].astype(int).astype(str),
                              'Q1': _numbers(raw[names['Q1']]), 'Total': _numbers(raw[total]),
                              **{s: _numbers(raw[names[s]]).fillna(0) for s in SOURCES}})
        lines['j'] = lines['Code'].map(labels)
        if t == '2012Q3':
            for s, coded in CODED_999.items():
                hit = lines[s].eq(999)
                assert sorted(zip(lines['i'][hit], lines['Code'][hit])) == sorted(coded)
                lines.loc[hit, s] = 0
        ids = nga.updated_ids.get(t, {})
        lines['i'] = lines['i'].map(lambda x: ids.get(x, x))
        out[t] = lines
    return out


def _labels(nga, t):
    """{item code: the food's name on the visit's own form}, from ``harmonize_food``."""
    table = nga.categorical_mapping['harmonize_food']
    code = _numbers(table['Code'])
    # The one reviewed alias: nigeria._food_item_labels, CONTENTS.org.
    names = table[t].replace('Other Spices (e.g. Maggi)', 'Other Spices')
    return {str(int(c)): name for c, name in zip(code, names) if c < 1000 and pd.notna(name)}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_every_released_amount_is_served_once(served, released, t):
    lines = released[t]
    want = lines.melt(['i', 'j'], SOURCES, 's', 'Quantity').query('Quantity > 0')
    want = want.set_index(['i', 'j', 's'])['Quantity'].sort_index()
    got = served.xs(t, level='t')
    assert got.index.is_unique and got.index.get_level_values('v').notna().all()
    assert got.index.get_level_values('s').value_counts()[SOURCES].tolist() == COUNTS[t][0]
    assert int(got['Quantity_kg'].isna().sum()) == COUNTS[t][2]
    # One unit per household and food, so its sources can be added.  In 21 foods of 2012Q3
    # and nine of 2013Q1 one source has no unit; the rest have two units.
    units = got.reset_index().groupby(['i', 'j'])['u'].agg(lambda u: '|'.join(sorted(set(u))))
    mixed = units[units.str.contains('|', regex=False)]
    assert len(mixed) == {'2012Q3': 25, '2013Q1': 10}.get(t, 0)
    assert mixed[~mixed.str.contains('Unknown')].to_dict() == (
        {'2013Q1': {('230041', 'Bread'): 'Kg|g'},
         '2012Q3': {('180034', 'Okra--fresh'): 'Kg|g', ('80126', 'Bread'): 'Kg|tiya',
                    ('30133', 'Other vegetables (fresh or canned)'): 'Kg|g',
                    ('30139', 'Gari--yellow'): 'Kg|g'}}.get(t, {}))
    got = got['Quantity'].droplevel(['v', 'u']).reorder_levels(['i', 'j', 's']).sort_index()
    pd.testing.assert_series_equal(got.astype(float), want, check_index_type=False,
                                   check_exact=True)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_the_sources_add_up_to_the_stated_total(released, t):
    eaten = released[t].query('Q1 == 1')
    assert len(eaten) == COUNTS[t][1]
    assert int((~eaten['Total'].gt(0)).sum()) == {'2012Q3': 48, '2013Q1': 8, '2015Q3': 5}.get(t, 0)
    parts = eaten[SOURCES].sum(axis=1)
    off = eaten[~((parts - eaten['Total']).abs() <= 1e-4 * eaten['Total'].clip(lower=1))]
    if t == '2015Q3':
        # Beside the 129 without a source: 25 short, 4 over, 7 with another amount and unit.
        assert int(parts[off.index].gt(0).sum()) == 25 + 4 + 7
        return
    if t == '2012Q3':
        # 216 short, 72 over, 95 with another or no unit, 16 without a total.
        assert int(parts[off.index].gt(0).sum()) == 216 + 72 + 95 + 16
        return
    if t == '2013Q1':
        # 53 short, 14 over, 22 with another or no unit, five without a total.
        assert int(parts[off.index].gt(0).sum()) == 53 + 14 + 22 + 5
        return
    keys = sorted(zip(off['i'], off['Code']))
    assert keys == (sorted(NO_SOURCE + SHORT) if t == '2016Q1' else [])


def _expected_no_source(released, t):
    """The Yes lines with no amount from any source, and the check of who they are."""
    lines = released[t].query('Q1 == 1 and purchased + produced + inkind == 0')
    if t == '2015Q3':
        assert lines['i'].value_counts().to_dict() == NO_SOURCE_2015Q3
    elif t == '2012Q3':
        found = lines['i'].value_counts()
        assert (len(lines), len(found)) == (245, 130)
        assert found[found > 5].to_dict() == NO_SOURCE_2012Q3
    else:
        assert sorted(zip(lines['i'], lines['Code'])) == {
            '2013Q1': NO_SOURCE_2013Q1, '2016Q1': NO_SOURCE}.get(t, [])
    return set(zip(lines['i'], lines['j']))


@pytest.mark.requires_s3
@pytest.mark.parametrize('t, q', [('2012Q3', 's7bq'), ('2013Q1', 's10bq'), ('2015Q3', 's7bq'), ('2016Q1', 's10bq')])
def test_the_foods_without_a_source_are_returned(nga, served, released, t, q):
    key = KEY.replace('w3', 'w2') if ROUNDS[t] == '2012-13' else KEY
    inputs = nga.derivation_inputs(key)
    assert set(inputs.index.get_level_values('t')) == (
        {'2012Q3', '2013Q1'} if ROUNDS[t] == '2012-13' else {'2015Q3', '2016Q1'})
    inputs = inputs.xs(t, level='t')
    assert inputs.index.is_unique and set(inputs.index) == _expected_no_source(released, t)
    # Nine of 2012Q3 have an amount, the missing-value code, and it is shown.
    amounts = inputs[[f'{q}5a', f'{q}6a', f'{q}7a']].fillna(0).to_numpy()
    assert sorted(amounts[amounts != 0]) == ([999.0] * 9 if t == '2012Q3' else [])
    assert int((~inputs[f'{q}2a'].gt(0)).sum()) == {'2012Q3': 32, '2013Q1': 3, '2015Q3': 5}.get(t, 0)
    assert served.attrs['derivations']['Nigeria'][key]['rows'] == 0


@pytest.mark.requires_s3
def test_the_foods_without_an_answer_are_returned(nga, served, released):
    lines = nga.derivation_inputs(NOT_RECORDED)
    assert lines.index.is_unique and lines.index.names == ['t', 'i', 'j']
    for t in ROUNDS:
        answers = released[t].pivot(index='i', columns='j', values='Q1')
        want = answers.isna().stack()
        got = lines[lines.index.get_level_values('t') == t].droplevel('t')
        assert set(got.index) == set(want.index[want])
        absent = got[~got['InFile'].astype(bool)].index.get_level_values('i')
        assert absent.value_counts().to_dict() == NO_LINE.get(t, {})
        rows = served.xs(t, level='t').reset_index().set_index(['i', 'j'])
        both = rows[rows.index.isin(got.index)]
        if t == '2012Q3':
            assert (len(got), int(got['InFile'].astype(bool).sum())) == (9466, 9460)
            blank = got.groupby('i').size().eq(96)
            assert (int(blank.sum()), int((~blank).sum())) == (96, 31)
            assert both.index.tolist() == [('310028', 'Guinea corn/sorghum')]
            assert both[['s', 'u', 'Quantity']].values.tolist() == [['purchased', 'mudu', 5.0]]
        else:
            assert both.empty
    # Elsewhere one line of the file is without an answer.
    later = lines[lines.index.get_level_values('t') != '2012Q3']
    assert later.index[later['InFile'].astype(bool)].tolist() == [
        ('2013Q1', '280064', 'Other alcoholic beverages')]
    assert served.attrs['derivations']['Nigeria'][NOT_RECORDED]['rows'] == 0


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_a_missing_row_means_no_except_those(served, released, t):
    lines = released[t].set_index(['i', 'j'])
    rows = served.xs(t, level='t').reset_index().set_index(['i', 'j']).index.unique()
    missing = lines[~lines.index.isin(rows)]
    assert set(missing.index[missing['Q1'].eq(1)]) == _expected_no_source(released, t)
    assert int(missing['Q1'].isna().sum()) == {'2012Q3': 9459, '2013Q1': 1}.get(t, 0)


def _guide_example(marker='def ate'):
    code = [c for c in re.findall(r'```python\n(.*?)```', GUIDE.read_text(encoding='utf-8'), re.S)
            if marker in c]
    assert len(code) == 1
    return code[0]


def _check_answers(got, released, t):
    answers = released[t].pivot(index='i', columns='j', values='Q1')
    want = answers.eq(1)
    if t in NO_SOURCE_KEYS:
        want = want.astype('boolean').mask(answers.isna())
    pd.testing.assert_frame_equal(got.sort_index().sort_index(axis=1),
                                  want.sort_index().sort_index(axis=1),
                                  check_index_type=False, check_column_type=False, check_names=False)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_the_guides_yes_no_table_is_the_released_answers(nga, released, t):
    scope = {'nga': nga, 'pd': pd}
    exec(_guide_example(), scope)
    _check_answers(scope['ate'](t), released, t)


@pytest.mark.requires_s3
def test_the_guides_averages_leave_out_the_households_that_answered_nothing(nga, served, released):
    scope = {'nga': nga, 'pd': pd}
    exec(_guide_example() + _guide_example('foods_eaten ='), scope)
    lines = released['2012Q3']
    everyone, asked = set(lines['i']), set(lines['i'][lines['Q1'].notna()])
    assert set(scope['answers'].index) == asked and (len(everyone), len(asked)) == (4697, 4601)
    # Recomputed from the file and the served rows; then with the 96 as zeros.
    foods, kilos = int(lines['Q1'].eq(1).sum()), served.xs('2012Q3', level='t')['Quantity_kg'].sum()
    np.testing.assert_allclose(scope['foods_eaten'], foods / 4601)
    np.testing.assert_allclose(scope['kg_eaten'], kilos / 4601)
    assert [round(float(x), 1) for x in (foods / 4601, kilos / 4601, foods / 4697, kilos / 4697)] == [
        15.1, 42.9, 14.8, 42.0]
    # These ate something and have no row, because none of it has a source.
    eaters = set(lines['i'][lines['Q1'].eq(1)])
    assert eaters - set(served.xs('2012Q3', level='t').index.get_level_values('i')) == NO_ROW_2012Q3


@pytest.mark.requires_s3
def test_the_guides_example_refuses_a_visit_that_is_not_served(nga):
    scope = {'nga': nga, 'pd': pd}
    exec(_guide_example(), scope)
    with pytest.raises(ValueError, match='food_consumed does not serve 2010Q3'):
        scope['ate']('2010Q3')


#: The guide's example as a user runs it: a new process, everything already built.
TABLES = """
import sys
import pandas as pd
import lsms_library as ll
nga = ll.Country('Nigeria')
nga.food_consumed(), nga.interview_date()
"""
FRESH = TABLES + """
assert 'nigeria' not in sys.modules, 'a wave was built: the cache is not warm'
{example}
ate({t!r}).to_pickle(sys.argv[1])
"""


def _new_process(code, *args):
    """Run *code* with the caches in use, whatever mode this session is in."""
    env = {k: v for k, v in os.environ.items()
           if k not in ('LSMS_NO_CACHE', 'LSMS_BUILD_BACKEND')}
    child = subprocess.run([sys.executable, '-c', code, *args], env=env, capture_output=True,
                           text=True, cwd=Path(ll.__file__).resolve().parents[1])
    assert child.returncode == 0, child.stderr[-2000:]


@pytest.fixture(scope='module')
def warm_cache():
    """The two tables, cached with every wave.  This session may not leave them so:
    under LSMS_NO_CACHE (`make test-full`) a one-wave call leaves a one-wave cache, and
    LSMS_BUILD_BACKEND=make leaves none.  So a new process fills it."""
    _new_process(TABLES)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', NO_SOURCE_KEYS)
def test_the_guides_example_runs_in_a_new_process_on_a_warm_cache(warm_cache, released, tmp_path, t):
    out = tmp_path / 'ate.pkl'
    _new_process(FRESH.format(example=_guide_example(), t=t), str(out))
    _check_answers(pd.read_pickle(out), released, t)


@pytest.mark.requires_s3
@pytest.mark.parametrize('table', ['food_acquired', 'food_own_gift_7d'])
def test_own_production_and_gifts_equal_the_other_tables(nga, served, table):
    other = getattr(nga, table)()
    waves = ['2018Q3', '2019Q1'] if table == 'food_own_gift_7d' else list(ROUNDS)

    def rows(frame):
        level = frame.index.get_level_values
        frame = frame[level('t').isin(waves) & level('s').isin(['produced', 'inkind'])
                      & frame['Quantity'].gt(0)]
        frame = frame[['Quantity', 'Quantity_kg']].astype(float)
        return frame.reorder_levels(['t', 'v', 'i', 'j', 'u', 's']).sort_index()

    got, want = rows(served), rows(other)
    pd.testing.assert_series_equal(got['Quantity'], want['Quantity'], check_exact=True,
                                   check_index_type=False)
    want.index = got.index      # equal above; only the text dtype differs
    both = got['Quantity_kg'].notna() & want['Quantity_kg'].notna()
    np.testing.assert_allclose(got['Quantity_kg'][both], want['Quantity_kg'][both], rtol=1e-6)
    # food_acquired leaves the kilograms of a metric unit to the unit's name (waves 2 and 3).
    only = got.index[got['Quantity_kg'].notna() & want['Quantity_kg'].isna()]
    assert set(only.get_level_values('t')) <= set(NO_SOURCE_KEYS)
    assert set(only.get_level_values('u')) <= {'Kg', 'g', 'l', 'cl'}
    assert not (got['Quantity_kg'].isna() & want['Quantity_kg'].notna()).any()


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', ['2015Q3', '2016Q1'])
def test_the_wave_3_metric_factors_are_the_release_tables_own(served, t):
    table = get_dataframe(str(NGA / '2015-16' / 'Data' / 'food_conv_w3.dta'),
                          convert_categoricals=False)
    metric = table[table['unit_cd'].isin([1, 2, 3, 4])]
    scale = metric['unit_cd'].map({1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01})
    zones = metric.filter(regex=r'^conv_').astype(float)
    assert len(metric) == 224 and np.isclose(zones, scale.to_numpy()[:, None], rtol=1e-5).all()
    # A metric factor is served exactly where the table has the row, so the label is true.
    lines = served.xs(t, level='t').reset_index()
    lines = lines[lines['u'].isin(['Kg', 'g', 'l', 'cl'])]
    codes = {name: int(code) for code, name in _labels(ll.Country('Nigeria'), t).items()}
    asked = pd.MultiIndex.from_arrays([lines['j'].map(codes),
                                       lines['u'].map({'Kg': 1, 'g': 2, 'l': 3, 'cl': 4})])
    listed = asked.isin(set(zip(metric['item_cd'].astype(int), metric['unit_cd'].astype(int))))
    assert (lines['KgFactorSource'].eq('conversion-table').fillna(False) == listed).all()
    assert int((~listed).sum()) == (1 if t == '2015Q3' else 0)


@pytest.mark.requires_s3
def test_country_wave_and_feature_serve_the_same_rows(nga, served):
    for t in ROUNDS:
        frame = nga[t].food_consumed()
        assert int((frame.index.get_level_values('t') == t).sum()) == sum(COUNTS[t][0])
    feature = ll.Feature('food_consumed')(['Nigeria'], currency=None)
    assert list(feature.index.names) == ['country', 't', 'v', 'i', 'j', 'u', 's']
    feature = feature.droplevel('country').sort_index()
    pd.testing.assert_series_equal(
        feature['Quantity'].astype(float),
        served['Quantity'].reorder_levels(feature.index.names).sort_index().astype(float))
    assert len(nga.food_consumed(waves=['2010Q3'])) == 0


@pytest.mark.requires_s3
def test_it_does_not_carry_the_purchase_recall_record(nga, served):
    assert set(served['RecallWindow']) == {'7 days'}
    pooled = ll.Feature('food_consumed')(['Nigeria'])
    assert 'recall' not in served.attrs and 'recall' not in pooled.attrs
    # Every other table keeps it, and this one keeps its other records.
    assert set(nga.food_acquired().attrs['recall']) == {'Nigeria'}
    assert {'population', 'derivations'} <= set(served.attrs) & set(pooled.attrs)
