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
ROUNDS = {'2016Q1': '2015-16', '2019Q1': '2018-19', '2024Q1': '2023-24'}
SOURCES = ['purchased', 'produced', 'inkind']
KEY = 'Nigeria::food_consumed::w3-no-source-stated'
GUIDE = Path(__file__).resolve().parents[1] / 'docs' / 'guide' / 'food-consumed.md'
#: Counted on the raw files: rows by source, foods eaten, rows without kilograms.
COUNTS = {'2016Q1': ([67930, 8968, 4321], 80711, 1175),
          '2019Q1': ([75919, 12703, 7206], 95400, 424),
          '2024Q1': ([63590, 11133, 6417], 80702, 212)}
#: 2016Q1 foods whose sources do not add up to the stated total: (household, item code).
NO_SOURCE = [('130008', '42'), ('360054', '28'), ('90109', '75')]
SHORT = [('10042', '52'), ('320007', '146'), ('320007', '51'), ('320007', '72')]
pytestmark = pytest.mark.filterwarnings('ignore')
NA = np.nan


def _hook(t):
    return ll.Country('Nigeria')[t].formatting_functions['food_consumed']


def _block(t):
    return load_yaml(NGA / ROUNDS[t] / '_' / 'data_info.yml')['food_consumed']


def _lines(rows, t='2019Q1'):
    """Lines of a W4 or W5 file: gate, three sources, unit, size, factor, other text."""
    frame = pd.DataFrame(rows, columns=['j', 'Q1', *SOURCES, 'Unit', 'Size', 'Factor', 'Other'])
    return frame.assign(t=t, i='h').set_index(['t', 'i', 'j'])


@pytest.mark.parametrize('t', ['2019Q1', '2024Q1'])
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


def test_an_unusable_unit_is_unknown_and_a_contradicted_gram_has_no_kilograms():
    out = _hook('2024Q1')(_lines([
        ('10', 1, 1.0, 0, 0, NA, NA, NA, None),
        ('11', 1, 500.0, 0, 0, 2, NA, 1.0, None),
        ('13', 1, 500.0, 0, 0, 2, NA, 0.001, None),
        ('14', 1, 3.0, 0, 0, 240, 24, 0.75, None)], '2024Q1')).reset_index()
    assert sorted(out['u']) == ['Bottle/Can (75 cl)', 'Unknown', 'Unknown', 'g']
    assert sorted(out['Quantity_kg'].fillna(-1)) == [-1, -1, 0.5, 2.25]
    assert out.loc[out['Quantity_kg'].isna(), 'KgFactor'].dropna().tolist() == [1.0]


def test_2016_reads_each_sources_own_unit_and_the_release_table(monkeypatch):
    zones = ['conv_NC_1', 'conv_NE_2', 'conv_NW_3', 'conv_SE_4', 'conv_SS_5', 'conv_SW_6']
    table = pd.DataFrame([{'item_cd': 10, 'unit_cd': 20, 'unit_other': '', 'note': '',
                           **dict(zip(zones, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]))}])
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda fn, **kw: {
        'food_conv_w3.dta': table}[Path(fn).name])
    row = dict.fromkeys(_block('2016Q1')['myvars'], NA) | {'Q1': 1, 'purchased': 2.0, 'purchased_Unit': 20,
                                      'produced': 500.0, 'produced_Unit': 2, 'inkind': 1.0,
                                      'Zone': 3}
    frame = pd.DataFrame([row]).assign(t='2016Q1', i='h', j='10').set_index(['t', 'i', 'j'])
    out = _hook('2016Q1')(frame).reset_index().set_index('s')
    assert out['u'].to_dict() == {'purchased': 'small congo', 'produced': 'g', 'inkind': 'Unknown'}
    assert out['Quantity_kg'].fillna(-1).to_dict() == {'purchased': 6.0, 'produced': 0.5, 'inkind': -1}
    assert out['KgFactorSource'].fillna('').to_dict() == {
        'purchased': 'conversion-table', 'produced': 'conversion-table', 'inkind': ''}


GOOD = (NA, NA, NA, 1, NA, 1.0, None)


@pytest.mark.parametrize('what,rows', [
    ('no Yes or No', [('10', NA, *GOOD)]), ('no Yes or No', [('10', 3, *GOOD)]),
    ('answer No', [('10', 2, 1.0, *GOOD[1:])]),
    ('negative', [('10', 1, 1.0, -1.0, *GOOD[2:])]),
    ('no amount from any source', [('10', 1, 0.0, *GOOD[1:])]),
    ('repeated', [('10', 1, 1.0, *GOOD[1:]), ('10', 2, *GOOD)]),
    ('blank', [(None, 2, *GOOD)])])
def test_a_line_that_would_make_a_missing_row_ambiguous_is_refused(what, rows):
    with pytest.raises(Exception, match=what) as caught:
        _hook('2019Q1')(_lines(rows))
    assert type(caught.value).__name__ == 'NigeriaFoodConsumedError'
    assert not isinstance(caught.value, (KeyError, ValueError, RuntimeError))


def test_declarations():
    declared = {path.parent.parent.name for path in NGA.glob('*/_/data_info.yml')
                if 'food_consumed' in load_yaml(path)}
    assert declared == set(ROUNDS.values())
    # The amounts eaten.  Not the purchase: W3 q3, W4 q9, W5 q7.
    read = {t: [_block(t)['myvars'][s] for s in SOURCES] for t in ROUNDS}
    assert read == {'2016Q1': ['s10bq5a', 's10bq6a', 's10bq7a'],
                    '2019Q1': ['s10bq5a', 's10bq6a', 's10bq7a'],
                    '2024Q1': ['s5bq3', 's5bq4', 's5bq5']}
    units = {v for t in ROUNDS for k, v in _block(t)['myvars'].items()
             if k not in [*SOURCES, 'Q1', 'Zone']}
    assert {re.match(r's(?:10|5)bq\d+', v).group() for v in units} == {
        's10bq2', 's5bq2', 's10bq5', 's10bq6', 's10bq7'}
    # The 2016Q1 factor table is part of that wave's cache hash.
    assert 'food_conv_w3.dta' in set(_collect_file_paths_from_block(_block('2016Q1')))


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
        block = _block(t)
        names = block['myvars']
        raw = get_dataframe(str(NGA / folder / 'Data' / next(iter(block['file'][0]))),
                            convert_categoricals=False, missing_codes=False)
        labels = _labels(nga, t)
        total = names['Q1'].replace('q1', 'q2a')
        lines = pd.DataFrame({'i': raw['hhid'].astype(int).astype(str),
                              'Code': raw['item_cd'].astype(int).astype(str),
                              'Q1': _numbers(raw[names['Q1']]), 'Total': _numbers(raw[total]),
                              **{s: _numbers(raw[names[s]]).fillna(0) for s in SOURCES}})
        lines['j'] = lines['Code'].map(labels)
        ids = nga.updated_ids.get(t, {})
        lines['i'] = lines['i'].map(lambda x: ids.get(x, x))
        out[t] = lines
    return out


def _labels(nga, t):
    """{item code: the food's name on the visit's own form}, from ``harmonize_food``."""
    table = nga.categorical_mapping['harmonize_food']
    code = _numbers(table['Code'])
    return {str(int(c)): name for c, name in zip(code, table[t]) if c < 1000 and pd.notna(name)}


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
    # One unit per household and food, so its sources can be added.
    assert got.reset_index().groupby(['i', 'j'])['u'].nunique().max() == 1
    got = got['Quantity'].droplevel(['v', 'u']).reorder_levels(['i', 'j', 's']).sort_index()
    pd.testing.assert_series_equal(got.astype(float), want, check_index_type=False,
                                   check_exact=True)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_the_sources_add_up_to_the_stated_total(released, t):
    eaten = released[t].query('Q1 == 1')
    assert len(eaten) == COUNTS[t][1] and eaten['Total'].gt(0).all()
    parts = eaten[SOURCES].sum(axis=1)
    off = eaten[(parts - eaten['Total']).abs() > 1e-4 * eaten['Total'].clip(lower=1)]
    keys = sorted(zip(off['i'], off['Code']))
    assert keys == (sorted(NO_SOURCE + SHORT) if t == '2016Q1' else [])


@pytest.mark.requires_s3
def test_the_three_foods_without_a_source_are_returned(nga, served, released):
    inputs = nga.derivation_inputs(KEY)
    assert sorted(zip(inputs['hhid'].astype(int).astype(str),
                      inputs['item_cd'].astype(int).astype(str))) == NO_SOURCE
    assert (inputs['s10bq2a'] > 0).all() and inputs['s10bq2b'].notna().all()
    assert not inputs[['s10bq5a', 's10bq6a', 's10bq7a']].to_numpy().any()
    assert served.attrs['derivations']['Nigeria'][KEY]['rows'] == 0
    assert set(inputs.index) == set(
        released['2016Q1'].query('Q1 == 1 and purchased + produced + inkind == 0')
        .assign(t='2016Q1').set_index(['t', 'i', 'j']).index)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_a_missing_row_means_no_except_those_three(served, released, t):
    lines = released[t].set_index(['i', 'j'])
    rows = served.xs(t, level='t').reset_index().set_index(['i', 'j']).index.unique()
    missing = lines[~lines.index.isin(rows)]
    yes = missing[missing['Q1'] != 2]
    assert sorted(zip(yes.index.get_level_values('i'), yes['Code'])) == (
        NO_SOURCE if t == '2016Q1' else [])


def _guide_example():
    code = [c for c in re.findall(r'```python\n(.*?)```', GUIDE.read_text(encoding='utf-8'), re.S)
            if 'def ate' in c]
    assert len(code) == 1
    return code[0]


def _check_answers(got, released, t):
    want = released[t].pivot(index='i', columns='j', values='Q1').eq(1)
    pd.testing.assert_frame_equal(got.sort_index().sort_index(axis=1),
                                  want.sort_index().sort_index(axis=1),
                                  check_index_type=False, check_column_type=False, check_names=False)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', list(ROUNDS))
def test_the_guides_yes_no_table_is_the_released_answers(nga, released, t):
    scope = {'nga': nga}
    exec(_guide_example(), scope)
    _check_answers(scope['ate'](t), released, t)


#: The guide's example as a user runs it: a new process, everything already built.
FRESH = """
import sys
import pandas as pd
import lsms_library as ll
nga = ll.Country('Nigeria')
nga.food_consumed(), nga.interview_date()
assert 'nigeria' not in sys.modules, 'a wave was built: the cache is not warm'
{example}
ate({t!r}).to_pickle(sys.argv[1])
"""


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', ['2016Q1'])
def test_the_guides_example_runs_in_a_new_process_on_a_warm_cache(nga, served, released, tmp_path, t):
    nga.interview_date()
    out = tmp_path / 'ate.pkl'
    env = {k: v for k, v in os.environ.items() if k != 'LSMS_NO_CACHE'}
    child = subprocess.run([sys.executable, '-c', FRESH.format(example=_guide_example(), t=t), str(out)],
                           cwd=Path(ll.__file__).resolve().parents[1], env=env,
                           capture_output=True, text=True)
    assert child.returncode == 0, child.stderr[-2000:]
    _check_answers(pd.read_pickle(out), released, t)


@pytest.mark.requires_s3
@pytest.mark.parametrize('table', ['food_acquired', 'food_own_gift_7d'])
def test_own_production_and_gifts_equal_the_other_tables(nga, served, table):
    other = getattr(nga, table)()
    waves = ['2019Q1'] if table == 'food_own_gift_7d' else list(ROUNDS)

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
    # food_acquired leaves the kilograms of a metric unit to the unit's name (2016Q1).
    only = got.index[got['Quantity_kg'].notna() & want['Quantity_kg'].isna()]
    assert set(only.get_level_values('t')) <= {'2016Q1'}
    assert set(only.get_level_values('u')) <= {'Kg', 'g', 'l', 'cl'}
    assert not (got['Quantity_kg'].isna() & want['Quantity_kg'].notna()).any()


@pytest.mark.requires_s3
def test_the_2016_metric_factors_are_the_release_tables_own(served):
    table = get_dataframe(str(NGA / '2015-16' / 'Data' / 'food_conv_w3.dta'),
                          convert_categoricals=False)
    metric = table[table['unit_cd'].isin([1, 2, 3, 4])]
    scale = metric['unit_cd'].map({1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01})
    zones = metric.filter(regex=r'^conv_').astype(float)
    assert len(metric) == 224 and np.isclose(zones, scale.to_numpy()[:, None], rtol=1e-5).all()
    # Every metric food served has a row there, so the label "conversion-table" is true.
    lines = served.xs('2016Q1', level='t').reset_index()
    lines = lines[lines['u'].isin(['Kg', 'g', 'l', 'cl'])]
    codes = {name: int(code) for code, name in _labels(ll.Country('Nigeria'), '2016Q1').items()}
    asked = set(zip(lines['j'].map(codes), lines['u'].map({'Kg': 1, 'g': 2, 'l': 3, 'cl': 4})))
    assert asked <= set(zip(metric['item_cd'].astype(int), metric['unit_cd'].astype(int)))
    assert lines['KgFactorSource'].eq('conversion-table').all()


@pytest.mark.requires_s3
def test_country_wave_and_feature_serve_the_same_rows(nga, served):
    for t in ROUNDS:
        assert len(nga[t].food_consumed()) == sum(COUNTS[t][0])
    feature = ll.Feature('food_consumed')(['Nigeria'], currency=None)
    assert list(feature.index.names) == ['country', 't', 'v', 'i', 'j', 'u', 's']
    feature = feature.droplevel('country').sort_index()
    pd.testing.assert_series_equal(
        feature['Quantity'].astype(float),
        served['Quantity'].reorder_levels(feature.index.names).sort_index().astype(float))
    assert len(nga.food_consumed(waves=['2018Q3'])) == 0


@pytest.mark.requires_s3
def test_it_does_not_carry_the_purchase_recall_record(nga, served):
    assert set(served['RecallWindow']) == {'7 days'}
    pooled = ll.Feature('food_consumed')(['Nigeria'])
    assert 'recall' not in served.attrs and 'recall' not in pooled.attrs
    # Every other table keeps it, and this one keeps its other records.
    assert set(nga.food_acquired().attrs['recall']) == {'Nigeria'}
    assert {'population', 'derivations'} <= set(served.attrs) & set(pooled.attrs)
