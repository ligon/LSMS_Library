"""food_consumed (issue 2352): Nigeria's seven-day total of each listed food.

Synthetic: each wave's hook on hand-built lines.  Config: the declarations.
Data-gated (``requires_s3``): every served line against the released file."""
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.country import Country
from lsms_library.local_tools import (_collect_file_paths_from_block, get_dataframe,
                                      id_walk)
from lsms_library.paths import countries_root
from lsms_library.transformations import KNOWN_METRIC, S_VALUES
from lsms_library.yaml_utils import load_yaml

NGA = countries_root() / 'Nigeria'
ROUNDS = {'2016Q1': '2015-16', '2019Q1': '2018-19', '2024Q1': '2023-24'}
GUIDE = Path(__file__).resolve().parents[1] / 'docs' / 'guide' / 'food-consumed.md'
#: (lines, Yes, No, factor on a Yes, "other" units, blank units, unlisted units, metric
#: conflicts), counted on the raw files.
COUNTS = {'2016Q1': (531280, 80711, 450569, 79547, 414, 0, 0, 0),
          '2019Q1': (547360, 95400, 451960, 94977, 8, 2, 0, 0),
          '2024Q1': (509220, 80702, 428518, 80492, 20, 0, 1, 1)}
#: Yes lines where the three source parts are in Q2's unit, and of these the lines where
#: they add up to Q2.  Parts: purchases, own production, gifts and other.
PARTS = {'2016Q1': (['s10bq5a', 's10bq6a', 's10bq7a'], 80709, 80702),
         '2019Q1': (['s10bq5a', 's10bq6a', 's10bq7a'], 95400, 95400),
         '2024Q1': (['s5bq3', 's5bq4', 's5bq5'], 80702, 80702)}


def _hook(t):
    return ll.Country('Nigeria')[t].formatting_functions['food_consumed']


def _block(t):
    return load_yaml(NGA / ROUNDS[t] / '_' / 'data_info.yml')['food_consumed']


def _lines(rows, t='2019Q1'):
    """Raw lines of a W4 or W5 file: gate, amount, unit, size, factor."""
    frame = pd.DataFrame(rows, columns=['j', 'Consumed', 'Quantity', 'UnitCode', 'SizeCode',
                                        'KgFactor', 'UnitOther'])
    return frame.assign(t=t, i='h').set_index(['t', 'i', 'j'])


NA = np.nan


def test_no_zero_blank_and_unusable_amounts_stay_apart():
    out = _hook('2019Q1')(_lines([
        ('10', 1, 2.0, 20, 0, 0.75, None), ('11', 2, NA, NA, NA, NA, None),
        ('13', 1, 0.0, 1, NA, 1.0, None), ('14', 1, NA, 1, NA, 1.0, ''),
        ('16', 1, -5.0, 1, NA, 1.0, None), ('17', NA, NA, NA, NA, NA, None)])).reset_index()
    assert out['QuantityStatus'].tolist() == ['positive', 'not-asked', 'zero', 'blank',
                                              'invalid', 'blank']
    assert out['Consumed'].isna().tolist() == [False] * 5 + [True]
    assert out['Consumed'].dropna().tolist() == [True, False, True, True, True]
    assert out['Quantity'].dropna().tolist() == [2.0, 0.0]
    assert out['Quantity_kg'].dropna().tolist() == [1.5, 0.0]
    # Metadata is on every line, a No included: no line is an all-null row.
    assert out[['QuantityStatus', 'RecallWindow', 'Question', 'Code']].notna().all().all()
    assert set(out['RecallWindow']) == {'7 days'}
    no = out[out['QuantityStatus'] == 'not-asked']
    assert no[['Quantity', 'u', 'UnitStatus', 'KgFactor', 'KgFactorSource',
               'Quantity_kg']].isna().all().all()


@pytest.mark.parametrize('t', ['2019Q1', '2024Q1'])
def test_units_sizes_and_factors_are_the_lines_own(t):
    out = _hook(t)(_lines([
        ('10', 1, 2.0, 20, 0, 0.75, None), ('11', 1, 3.0, 240, 24, 0.75, None),
        ('13', 1, 1.0, 1, NA, 1.0, None), ('14', 1, 1.0, NA, NA, NA, None),
        ('16', 1, 1.0, 777, NA, 2.0, None), ('17', 1, 1.0, 900, NA, NA, 'a gourd'),
        ('18', 1, 500.0, 2, NA, 1.0, None)], t)).reset_index()
    assert out['UnitStatus'].tolist() == ['decoded', 'decoded', 'decoded', 'blank', 'unmapped',
                                          'other-specify', 'metric-conflict']
    assert out['u'].tolist()[0] == 'small congo' and out['u'].tolist()[2] == 'Kg'
    # An unusable unit is Unknown; what was recorded stays beside it.
    assert out['u'].tolist()[3:5] + out['u'].tolist()[6:] == ['Unknown'] * 3
    assert out['UnitCode'].fillna('').tolist() == ['20', '240', '1', '', '777', '900', '2']
    assert out['UnitOther'].fillna('').tolist() == [''] * 5 + ['a gourd', '']
    assert out['Size'].fillna('').tolist() == ['small', '75 cl'] + [''] * 5
    assert out['KgFactor'].fillna(-1).tolist() == [0.75, 0.75, 1.0, -1, 2.0, -1, 1.0]
    assert out['Quantity_kg'].fillna(-1).tolist() == [1.5, 2.25, 1.0, -1, 2.0, -1, -1]
    source = out['KgFactorSource'].fillna('').tolist()
    assert source == ['food-file'] * 3 + ['', 'food-file', '', 'food-file']


def test_2016_reads_its_factor_from_the_release_table_at_the_households_zone(monkeypatch):
    zones = ['conv_NC_1', 'conv_NE_2', 'conv_NW_3', 'conv_SE_4', 'conv_SS_5', 'conv_SW_6']
    table = pd.DataFrame([{'item_cd': 10, 'unit_cd': 20, 'unit_other': '', 'note': '',
                           **dict(zip(zones, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]))}])
    read = []
    monkeypatch.setattr(local_tools, 'get_dataframe',
                        lambda fn, **kw: read.append(Path(fn).name) or table)
    frame = pd.DataFrame([('10', 1, 2.0, 20, None, 3), ('11', 1, 2.0, 20, None, 3),
                          ('13', 1, 500.0, 2, None, 3), ('14', 2, NA, NA, None, 3)],
                         columns=['j', 'Consumed', 'Quantity', 'UnitCode', 'UnitOther', 'Zone'])
    out = _hook('2016Q1')(frame.assign(t='2016Q1', i='h').set_index(['t', 'i', 'j']))
    assert read == ['food_conv_w3.dta']
    assert out['KgFactor'].fillna(-1).tolist() == [3.0, -1, 0.001, -1]
    assert out['Quantity_kg'].fillna(-1).tolist() == [6.0, -1, 0.5, -1]
    assert out['KgFactorSource'].fillna('').tolist() == ['conversion-table', '',
                                                         'conversion-table', '']


@pytest.mark.parametrize('rows', [
    [('10', 3, NA, NA, NA, NA, None)], [('10', 'Yes', 1.0, 1, NA, 1.0, None)],
    [('10', 2, 1.0, 1, NA, 1.0, None)],                                  # an amount on a No
    [('10', 1, 1.0, 1, NA, 1.0, None), ('10', 2, NA, NA, NA, NA, None)],  # a repeated item
    [(None, 2, NA, NA, NA, NA, None)]])
def test_a_line_it_cannot_read_is_refused(rows):
    with pytest.raises(Exception) as caught:
        _hook('2019Q1')(_lines(rows))
    assert type(caught.value).__name__ == 'NigeriaFoodConsumedError'
    assert not isinstance(caught.value, (KeyError, ValueError, RuntimeError))


def test_declarations():
    declared = {path.parent.parent.name for path in NGA.glob('*/_/data_info.yml')
                if 'food_consumed' in load_yaml(path)}
    assert declared == set(ROUNDS.values())
    # Q2's own unit, size and factor; nothing from the purchase questions.
    read = {t: {v for k, v in _block(t)['myvars'].items() if k != 'Zone'} for t in ROUNDS}
    assert read == {'2016Q1': {'s10bq1', 's10bq2a', 's10bq2b', 's10bq2b_os'},
                    '2019Q1': {'s10bq1', 's10bq2a', 's10bq2b', 's10bq2b_os', 's10bq2c',
                               's10bq2_cvn'},
                    '2024Q1': {'s5bq1', 's5bq2a', 's5bq2b', 's5bq2b_os', 's5bq2c', 's5bq2_cvn'}}
    # The 2016Q1 factor table is part of that wave's cache hash.
    assert 'food_conv_w3.dta' in set(_collect_file_paths_from_block(_block('2016Q1')))


def test_it_is_a_table_of_its_own_and_not_a_source_of_food_acquired():
    info = load_yaml(countries_root().parent / 'data_info.yml')
    assert info['Index Info']['index_info']['food_consumed'] == '(t, v, i, j)'
    assert not {'consumed', 'total'} & set(S_VALUES)
    for folder in ROUNDS.values():
        script = (NGA / folder / '_' / 'food_acquired.py').read_text(encoding='utf-8')
        assert not re.search(r"'quantity': 's(10|5)bq2a?'", script)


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
def served():
    with pytest.warns(Warning):      # the released csv files and the panel's cluster ids
        return ll.Country('Nigeria').food_consumed()


def _raw(t):
    block = _block(t)
    path = NGA / ROUNDS[t] / 'Data' / next(iter(block['file'][0]))
    return get_dataframe(str(path), convert_categoricals=False, missing_codes=False), block


def _numbers(column):
    return pd.to_numeric(column, errors='coerce').astype(float)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('t', list(ROUNDS))
def test_every_released_line_is_served(served, t):
    raw, block = _raw(t)
    names = block['myvars']
    want = pd.DataFrame({
        't': t, 'i': raw['hhid'].astype(int).astype(str), 'Code': raw['item_cd'].astype(int).astype(str),
        'gate': _numbers(raw[names['Consumed']]), 'Quantity': _numbers(raw[names['Quantity']]),
        'UnitCode': _numbers(raw[names['UnitCode']])}).set_index(['t', 'i', 'Code'])
    if 'KgFactor' in names:
        want['KgFactor'] = _numbers(raw[names['KgFactor']]).to_numpy()
    want = id_walk(want, ll.Country('Nigeria').updated_ids).sort_index()
    got = served.xs(t, level='t', drop_level=False).reset_index()
    assert got['v'].notna().all()
    assert got.groupby('Code')['j'].nunique().eq(1).all()
    assert got['j'].nunique() == got['Code'].nunique()
    got = got.astype({'i': str, 'Code': str}).set_index(['t', 'i', 'Code']).sort_index()
    assert got.index.is_unique
    pd.testing.assert_index_equal(got.index, want.index, exact=False)
    got['gate'] = got['Consumed'].map({True: 1.0, False: 2.0})
    for column in want:
        pd.testing.assert_series_equal(_numbers(got[column]), want[column], check_index=False,
                                       check_exact=True)
    yes = got['Consumed'].fillna(False)
    status = got['UnitStatus'].value_counts()
    counts = (len(got), int(yes.sum()), int((~yes).sum()), int(got['KgFactor'].notna().sum()),
              *(int(status.get(k, 0)) for k in ('other-specify', 'blank', 'unmapped',
                                                'metric-conflict')))
    assert counts == COUNTS[t]


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_every_yes_has_a_positive_amount_and_no_no_has_one(served):
    by_answer = served.groupby('Consumed', dropna=False)['QuantityStatus'].unique()
    got = {bool(k): sorted(v) for k, v in by_answer.items()}
    assert got == {True: ['positive'], False: ['not-asked']}


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('t', list(ROUNDS))
def test_the_total_is_the_sum_of_its_source_parts(t):
    raw, block = _raw(t)
    names, (parts, comparable, equal) = block['myvars'], PARTS[t]
    raw = raw[_numbers(raw[names['Consumed']]).eq(1)]
    total = _numbers(raw[names['Quantity']])
    amounts = pd.DataFrame({p: _numbers(raw[p]) for p in parts})
    like = pd.Series(True, index=raw.index)
    if t == '2016Q1':       # each part has its own unit; later rounds ask it in Q2's
        for p in parts:
            like &= ~amounts[p].gt(0) | raw[p[:-1] + 'b'].eq(raw[names['UnitCode']])
    same = (amounts.sum(axis=1) - total).abs() <= 1e-4 * total.clip(lower=1)
    counts = (int(like.sum()), int((like & same).sum()))
    assert counts == (comparable, equal)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_the_2016_metric_factors_are_the_release_tables_own(served):
    table = get_dataframe(str(NGA / '2015-16' / 'Data' / 'food_conv_w3.dta'),
                          convert_categoricals=False)
    metric = table[table['unit_cd'].isin([1, 2, 3, 4])]
    scale = metric['unit_cd'].map({1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01})
    assert [KNOWN_METRIC[k] for k in ('kg', 'g', 'l', 'cl')] == [1.0, 0.001, 1.0, 0.01]
    zones = metric.filter(regex=r'^conv_').astype(float)
    on_scale = bool(np.isclose(zones, scale.to_numpy()[:, None], rtol=1e-5).all())
    assert on_scale and len(metric) == 224
    # Every metric food line served has a row there, so the label "conversion-table" is true.
    lines = served.xs('2016Q1', level='t')
    lines = lines[lines['Consumed'] & lines['UnitCode'].isin(['1', '2', '3', '4'])]
    asked = set(zip(lines['Code'].astype(int), lines['UnitCode'].astype(int)))
    assert asked <= set(zip(metric['item_cd'].astype(int), metric['unit_cd'].astype(int)))
    assert len(lines) == 22289 and lines['KgFactorSource'].eq('conversion-table').all()


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_country_wave_and_feature_serve_the_same_lines(served):
    sizes = {t: len(ll.Country('Nigeria')[t].grab_data('food_consumed')) for t in ROUNDS}
    assert sizes == {t: COUNTS[t][0] for t in ROUNDS}
    assert len(ll.Country('Nigeria')['2016Q1'].food_consumed()) == COUNTS['2016Q1'][0]
    feature = ll.Feature('food_consumed')(['Nigeria'], currency=None)
    names = list(feature.index.names)
    assert names == ['country', 't', 'v', 'i', 'j']
    feature = feature.droplevel('country').sort_index()
    pd.testing.assert_series_equal(
        feature['Quantity'].astype(float),
        served['Quantity'].reorder_levels(feature.index.names).sort_index().astype(float))
    rows = len(ll.Country('Nigeria').food_consumed(waves=['2018Q3']))
    assert rows == 0


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_the_guides_example(served, monkeypatch):
    code = re.search(r'```python\n(.*?)```', GUIDE.read_text(encoding='utf-8'), re.S).group(1)

    class Stub:
        def __init__(self, name):
            assert name == 'Nigeria'

        def food_consumed(self):
            return served

    monkeypatch.setattr(ll, 'Country', Stub)
    scope = {}
    exec(code, scope)
    rows = len(scope['eaten'])
    assert rows == sum(c[1] for c in COUNTS.values())
