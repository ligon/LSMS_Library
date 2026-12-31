"""GH #2847: the shared "did not sell" rule for ``crop_production``, without data.

Rulings of 2026-12-31.  D1: an explicit No with no amount is 0 sold and 0 value on
every served row of the crop the answer covers, marked ``Sale_response = gate-no``;
nothing else becomes 0 and no row is created.  D2: a No with no served row writes
nothing and is counted.  D3: ``gross_crop_revenue`` is missing, not 0, beside a sale
of unknown size.
"""
import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library
from lsms_library import crop_disposition
from lsms_library.transformations import gross_crop_revenue



@pytest.fixture(scope='module')
def R():
    from lsms_library import crop_sale_response
    return crop_sale_response


N = np.nan


def _rows(records):
    cols = ['i', 'plot_id', 'crop', 'season', 'Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold']
    return pd.DataFrame(records, columns=cols).set_index(['i', 'plot_id', 'crop'])


def _answers(R, records, on=('i', 'crop')):
    frame = pd.DataFrame(records, columns=[*on, 'gate', 'q', 'v'])
    return R.answers(frame[list(on)], frame['gate'].astype('boolean'), quantity=frame['q'],
                     value=frame['v'])


def test_the_vocabulary_is_crop_dispositions_plus_not_asked(R):
    assert set(R.RESPONSES) == set(crop_disposition.RESPONSES) | {'not-asked'}
    for name in ('REPORTED', 'GATE_NO', 'GATE_YES_BLANK', 'CODED', 'BLANK', 'CONTRADICTS_GATE'):
        assert getattr(R, name) == getattr(crop_disposition, name)
    assert R.COLUMN == 'Sale_response'


def test_the_canonical_schema_declares_the_column_with_those_spellings(R):
    path = lsms_library.__file__.replace('__init__.py', 'data_info.yml')
    info = yaml.safe_load(open(path, encoding='utf-8'))
    column = info['Columns']['crop_production']['Sale_response']
    assert column['optional'] is True and column['type'] == 'str'
    assert set(column['spellings']) == set(R.RESPONSES)


def test_a_line_is_classified_as_crop_disposition_classifies_it(R):
    gate = pd.array([False, False, False, True, True, True, pd.NA, pd.NA], dtype='boolean')
    q = [N, 0, 3, 3, 0, N, 2, N]
    got = R.classify(gate, q, [N] * 8)
    assert got.tolist() == ['gate-no', 'reported', 'contradicts-gate', 'reported',
                            'contradicts-gate', 'gate-yes-blank', 'reported', 'blank']
    assert got.tolist() == list(crop_disposition.responses(np.array(q, dtype=float), gate=gate)[0])
    # A positive value contradicts a No as a positive quantity does; a code is a code;
    # a documented skip is not-asked only where nothing is recorded.
    assert R.classify(pd.array([False], dtype='boolean'), [N], [50]).tolist() == ['contradicts-gate']
    assert R.classify(None, [N, 4], [N, N], coded=[True, False]).tolist() == ['coded', 'reported']
    assert R.classify(pd.array([pd.NA, pd.NA], dtype='boolean'), [N, 1], [N, N],
                      not_asked=[True, True]).tolist() == ['not-asked', 'reported']


def test_a_no_is_zero_on_every_row_of_its_crop_and_nowhere_else(R):
    rows = _rows([
        ('a', '1', 'mil', 'rainy', 5, N, N, pd.NA),      # No: three rows, two plots
        ('a', '2', 'mil', 'rainy', 6, N, N, pd.NA),
        ('a', '3', 'mil', 'rainy', N, N, N, pd.NA),
        ('a', '1', 'riz', 'rainy', 7, N, N, pd.NA),      # Yes with an amount on Farm-level
        ('a', 'Farm-level', 'riz', 'rainy', N, 9, 90, 'kg'),
        ('c', '1', 'mil', 'rainy', 3, N, N, pd.NA),      # Yes, no amount
        ('d', '1', 'mil', 'rainy', 4, N, N, pd.NA),      # unanswered
        ('f', '1', 'mil', 'rainy', 4, N, N, pd.NA),      # no record at all
    ])
    ans = _answers(R, [('a', 'mil', False, N, N), ('a', 'riz', True, 9, 90),
                       ('c', 'mil', True, N, N), ('d', 'mil', pd.NA, N, N),
                       ('e', 'mil', False, N, N)])           # D2: no served row
    out, report = R.serve(rows, ans, on=['i', 'crop'], clear=('Unit_sold',))
    assert len(out) == len(rows) and out.index.equals(rows.index)
    assert out['Sale_response'].fillna('NA').tolist() == ['gate-no'] * 3 + [
        'NA', 'reported', 'gate-yes-blank', 'blank', 'NA']
    assert out['Quantity_sold'].tolist()[:3] == out['Value_sold'].tolist()[:3] == [0, 0, 0]
    assert out['Quantity_sold'].iloc[4] == 9 and out['Value_sold'].iloc[4] == 90
    assert out[['Quantity_sold', 'Value_sold']].iloc[[3, 5, 6, 7]].isna().all(axis=None)
    assert out['Quantity'].equals(rows['Quantity'])
    # D2: counted, nothing written, no row made for household e.
    assert report['answers_without_row'] == {'gate-no': 1}
    assert 'e' not in out.index.get_level_values('i')
    assert report['gate_no_rows'] == 3 and report['rows'] == 8


def test_a_no_beside_an_amount_is_served_as_recorded(R):
    rows = _rows([('b', '1', 'mil', 'rainy', 1, N, N, pd.NA),
                  ('b', '2', 'mil', 'rainy', 2, 2, 20, 'kg'),
                  ('g', '1', 'mil', 'rainy', 2, 0, 0, pd.NA)])
    ans = _answers(R, [('b', 'mil', False, N, N), ('g', 'mil', False, N, N)])
    out, report = R.serve(rows, ans, on=['i', 'crop'], clear=('Unit_sold',))
    assert out['Quantity_sold'].tolist()[1:] == [2, 0] and out['Value_sold'].tolist()[1:] == [20, 0]
    assert out['Unit_sold'].iloc[1] == 'kg'
    # The positive amount contradicts the No; its sibling row gets no zero beside it.
    assert out['Sale_response'].iloc[1] == 'contradicts-gate'
    assert pd.isna(out['Quantity_sold'].iloc[0]) and pd.isna(out['Sale_response'].iloc[0])
    # A recorded 0 under a No is a recorded amount.
    assert out['Sale_response'].iloc[2] == 'reported'
    assert report['no_beside_amount_rows'] == 2 and report['gate_no_rows'] == 0


def test_a_zero_clears_the_sold_unit_and_never_a_recorded_one(R):
    rows = _rows([('a', '1', 'mil', 'rainy', 5, N, N, 'Sac'), ('a', '1', 'riz', 'rainy', 5, 1, 10, 'Sac')])
    ans = _answers(R, [('a', 'mil', False, N, N), ('a', 'riz', True, 1, 10)])
    out, report = R.serve(rows, ans, on=['i', 'crop'], clear=('Unit_sold',))
    assert pd.isna(out['Unit_sold'].iloc[0]) and out['Unit_sold'].iloc[1] == 'Sac'
    assert report['cleared'] == {'Unit_sold': 1}


def test_an_answer_speaks_for_its_season_and_module_only(R):
    rows = _rows([('a', '1', 'mil', 'rainy', 5, N, N, pd.NA), ('a', '1b', 'mil', 'dry', 5, N, N, pd.NA),
                  ('a', 'T', 'mil', 'tree', 5, N, N, pd.NA)])
    ans = _answers(R, [('a', 'mil', 'rainy', False, N, N)], on=('i', 'crop', 'season'))
    out, _ = R.serve(rows, ans, on=['i', 'crop', 'season'])
    assert out['Sale_response'].fillna('NA').tolist() == ['gate-no', 'NA', 'NA']
    assert out['Value_sold'].fillna(-1).tolist() == [0, -1, -1]
    # ``where`` keeps a household-crop answer off the rows of a module with no gate,
    # which are read from their own amounts: nothing recorded there says nothing.
    ans = _answers(R, [('a', 'mil', False, N, N)])
    out, _ = R.serve(rows, ans, on=['i', 'crop'], where=(rows['season'] != 'tree').to_numpy())
    assert out['Sale_response'].fillna('NA').tolist() == ['gate-no', 'gate-no', 'NA']
    assert out['Value_sold'].fillna(-1).tolist() == [0, 0, -1]


def test_lines_of_one_key_must_all_say_no(R):
    ans = _answers(R, [('a', 'mil', False, N, N), ('a', 'mil', True, N, N),
                       ('b', 'mil', False, N, N), ('b', 'mil', False, N, N),
                       ('c', 'mil', False, N, N), ('c', 'mil', pd.NA, N, N),
                       (pd.NA, 'mil', False, N, N)])
    got = dict(zip(ans['i'], ans['response']))
    assert got == {'a': 'gate-yes-blank', 'b': 'gate-no', 'c': 'blank'}
    assert ans.attrs == {'lines': 7, 'lines_without_key': 1}


def test_serve_refuses_a_repeated_answer_key(R):
    rows = _rows([('a', '1', 'mil', 'rainy', 5, N, N, pd.NA)])
    ans = pd.DataFrame({'i': ['a', 'a'], 'crop': ['mil', 'mil'], 'response': ['gate-no', 'blank']})
    with pytest.raises(R.SaleResponseError):
        R.serve(rows, ans, on=['i', 'crop'])


# ---------------------------------------------------------------- D3

def _production(records):
    cols = ['t', 'i', 'plot_id', 'crop', 'Quantity', 'Quantity_sold', 'Value_sold', 'Sale_response']
    return pd.DataFrame(records, columns=cols).set_index(['t', 'i', 'plot_id', 'crop'])


D3 = [
    ('w', 'no', '1', 'mil', 5, 0, 0, 'gate-no'),                 # sold nothing: 0
    ('w', 'no+yes', '1', 'mil', 5, 0, 0, 'gate-no'),             # a No and a Yes of unknown size
    ('w', 'no+yes', '1', 'riz', 5, N, N, 'gate-yes-blank'),
    ('w', 'no+blank', '1', 'mil', 5, 0, 0, 'gate-no'),           # a No and an unanswered gate, harvest
    ('w', 'no+blank', '1', 'riz', 5, N, N, 'blank'),
    ('w', 'no+blank0', '1', 'mil', 5, 0, 0, 'gate-no'),          # unanswered gate, NO harvest: stays 0
    ('w', 'no+blank0', '1', 'riz', N, N, N, 'blank'),
    ('w', 'no+skip', '1', 'mil', 5, 0, 0, 'gate-no'),            # a documented skip is not a sale
    ('w', 'no+skip', '1', 'riz', N, N, N, 'not-asked'),
    ('w', 'no+none', '1', 'mil', 5, 0, 0, 'gate-no'),            # a crop with no sale record
    ('w', 'no+none', '1', 'riz', 5, N, N, pd.NA),
    ('w', 'no+coded', '1', 'mil', 5, 0, 0, 'gate-no'),           # not one of the ruling's two cases
    ('w', 'no+coded', '1', 'riz', 5, N, N, 'coded'),
    ('w', 'no+qty', '1', 'mil', 5, 0, 0, 'gate-no'),             # a sold quantity with no receipt: nor this
    ('w', 'no+qty', '1', 'riz', 5, 3, N, 'reported'),
    ('w', 'sale+yes', '1', 'mil', 5, 2, 100, 'reported'),        # a positive sum is kept
    ('w', 'sale+yes', '1', 'riz', 5, N, N, 'gate-yes-blank'),
    ('w', 'yes', '1', 'riz', 5, N, N, 'gate-yes-blank'),         # all missing: absent, as before
]


def test_revenue_is_missing_beside_a_sale_of_unknown_size():
    revenue = gross_crop_revenue(_production(D3))
    got = revenue['Gross_crop_revenue'].droplevel('t').to_dict()
    assert got == {'no': 0, 'no+blank0': 0, 'no+skip': 0, 'no+none': 0, 'no+coded': 0, 'no+qty': 0,
                   'sale+yes': 100}
    assert revenue.attrs['gross_crop_revenue_unknown'] == {
        'zero_omitted': {'w': 2}, 'positive_lower_bound': {'w': 1}}


def test_revenue_by_crop_keeps_each_crops_own_zero():
    by_crop = gross_crop_revenue(_production(D3), by='j')['Gross_crop_revenue']
    assert by_crop.loc[('w', 'no+yes', 'mil')] == 0
    assert ('w', 'no+yes', 'riz') not in by_crop.index
    assert by_crop.loc[('w', 'sale+yes', 'mil')] == 100


def test_revenue_without_the_marker_is_the_plain_sum():
    frame = _production(D3)
    plain = gross_crop_revenue(frame.drop(columns='Sale_response'))
    assert len(plain) == 9 and plain['Gross_crop_revenue'].eq(0).sum() == 8
    assert 'gross_crop_revenue_unknown' not in plain.attrs
    # D3 removes zeros only: the total and the positive households do not move.
    marked = gross_crop_revenue(frame)
    assert marked['Gross_crop_revenue'].sum() == plain['Gross_crop_revenue'].sum() == 100
    assert set(marked.index) <= set(plain.index)
    # Another value column is summed as it always was.
    other = gross_crop_revenue(frame.assign(Value_harvested=frame['Value_sold']), value_col='Value_harvested')
    assert len(other) == 9 and 'gross_crop_revenue_unknown' not in other.attrs


# ---------------------------------------------------------------- Malawi conforms

from tests.test_gh1457_malawi_farm_level_sales import BAG, KG, malawi  # noqa: E402,F401
from tests.test_gh2775_malawi_no_sale_all_rows import _block, _build  # noqa: E402


@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('lines, expected', [
    ([(2, N, N, N)], ['gate-no', 'gate-no']),                 # a plain No: every row
    ([(1, 1, 3, 40)], ['NA', 'NA']),                          # a sale: on its Farm-level row
    ([(1, N, N, N)], ['gate-yes-blank'] * 2),                 # Yes, no amounts: unknown size
    ([(N, N, N, N)], ['blank', 'blank']),                     # unanswered
    ([(2, N, N, N), (N, N, N, N)], ['blank', 'blank']),       # a No beside a blank answer
    ([(2, N, N, N), (1, N, N, N)], ['gate-yes-blank'] * 2),   # a No beside a Yes without amounts
], ids=['no', 'sale', 'yes-blank', 'unanswered', 'no-and-blank', 'no-and-yes'])
def test_malawi_rows_carry_the_shared_marker(malawi, lines, expected):
    rows = _build(malawi, [('h', 'R1', 1, KG, 'shelled'), ('h', 'R2', 1, BAG, 'shelled')],
                  _block(malawi, [('h', 1, *line) for line in lines]))
    harvest = rows[rows.plot_id.ne('Farm-level')].sort_values('plot_id')
    assert harvest['Sale_response'].fillna('NA').tolist() == expected
    zero = harvest['Sale_response'].eq('gate-no').fillna(False)
    assert zero.equals(harvest['Sale_gate'].eq('no').fillna(False)
                       & harvest['Sale_coverage'].eq('blank').fillna(False))
    assert harvest.loc[zero, ['Quantity_sold', 'Value_sold']].eq(0).all(axis=None)
    # No Derivation key marks the zero: the column is the disclosure.
    assert harvest.loc[zero, 'Derivation'].isna().all()
    # Only a plain No changes a value.
    assert harvest.loc[~zero, ['Quantity_sold', 'Value_sold']].isna().all(axis=None)
    farm = rows[rows.plot_id.eq('Farm-level')]
    assert farm['Sale_response'].tolist() == ['reported'] * len(farm)
    assert '_sale_key_response' not in rows.columns


def test_malawi_marker_from_the_two_diagnostics(malawi):
    frame = pd.DataFrame({
        'Sale_gate': ['no', 'no', 'no', 'yes', 'yes', 'yes', 'unknown', 'mixed', pd.NA, pd.NA],
        'Sale_coverage': ['blank', 'complete', 'complete', 'complete', 'blank', 'complete',
                          'blank', 'complete', pd.NA, pd.NA],
        'Quantity_sold': [0, 2, 0, 2, N, 0, N, 2, 3, N],
        'Value_sold': [0, 20, 0, 20, N, 0, N, 20, 30, N]})
    got = malawi.with_sale_response(frame)['Sale_response'].fillna('NA').tolist()
    assert got == ['gate-no', 'contradicts-gate', 'reported', 'reported', 'gate-yes-blank',
                   'contradicts-gate', 'blank', 'reported', 'reported', 'NA']
