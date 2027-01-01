"""GH #2847: the shared "did not sell" rule for ``crop_production``, without data.

Rulings of 2026-12-31.  D1: an explicit No with no amount is 0 sold and 0 value on
every served row of the crop the answer covers, marked ``Sale_response = gate-no``;
nothing else becomes 0 and no row is created.  D2: a No with no served row writes
nothing and is counted.  D3: ``gross_crop_revenue`` is missing, not 0, beside a sale
of unknown size.  D4 (second round): what a sale of unknown size is; a positive sum
beside one is kept and marked a lower bound with a registered ``Derivation`` key.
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
    assert set(R.RESPONSES) == set(crop_disposition.RESPONSES) | {
        'not-asked', 'gate-no-harvest-unfinished'}
    assert R.GATE_NO_RESPONSES == ('gate-no', 'gate-no-harvest-unfinished')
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
    out, report = R.serve(rows, ans, on=['i', 'crop'], clear=('Unit_sold',),
                          recorded_zero='reported')
    assert out['Quantity_sold'].tolist()[1:] == [2, 0] and out['Value_sold'].tolist()[1:] == [20, 0]
    assert out['Unit_sold'].iloc[1] == 'kg'
    # The positive amount contradicts the No; its sibling row gets no zero beside it.
    assert out['Sale_response'].iloc[1] == 'contradicts-gate'
    assert pd.isna(out['Quantity_sold'].iloc[0]) and pd.isna(out['Sale_response'].iloc[0])
    # A recorded 0 under a No is a recorded amount, where the caller says it can be one.
    assert out['Sale_response'].iloc[2] == 'reported'
    assert report['no_beside_amount_rows'] == 2 and report['gate_no_rows'] == 0


def test_a_zero_filled_before_serve_is_refused(R):
    """``serve`` cannot tell a zero an earlier step filled from a recorded one (review
    F4): the row would read ``reported``, not ``gate-no``.  The answers recorded no
    amount, so by default a zero already on a No key's row raises."""
    rows = _rows([('g', '1', 'mil', 'rainy', 2, 0, 0, pd.NA)])
    ans = _answers(R, [('g', 'mil', False, N, N)])
    with pytest.raises(R.SaleResponseError, match='already hold a zero'):
        R.serve(rows, ans, on=['i', 'crop'])
    with pytest.raises(R.SaleResponseError):
        R.serve(rows, ans, on=['i', 'crop'], recorded_zero='gate-no')
    # A line that itself records the 0 is ``reported`` in the answers: no refusal.
    ans = _answers(R, [('g', 'mil', False, 0, 0)])
    out, _ = R.serve(rows, ans, on=['i', 'crop'])
    assert out['Sale_response'].tolist() == ['reported']


def test_a_no_on_an_unfinished_harvest_is_zero_under_its_own_name(R):
    """Values are 0 as for any No; the name says "no sale to date"."""
    gate = pd.array([False, False, True, pd.NA], dtype='boolean')
    assert R.classify(gate, [N, 4, N, N], [N] * 4, unfinished=[True] * 4).tolist() == [
        'gate-no-harvest-unfinished', 'contradicts-gate', 'gate-yes-blank', 'blank']
    keys = pd.DataFrame({'i': ['a', 'a', 'b', 'c', 'c'], 'crop': ['mil'] * 5})
    ans = R.answers(keys, pd.array([False, False, False, False, True], dtype='boolean'),
                    unfinished=[True, False, False, True, True])
    assert dict(zip(ans['i'], ans['response'])) == {
        'a': 'gate-no-harvest-unfinished', 'b': 'gate-no', 'c': 'gate-yes-blank'}
    rows = _rows([('a', '1', 'mil', 'rainy', 5, N, N, 'Sac'), ('a', '2', 'mil', 'rainy', N, N, N, pd.NA),
                  ('b', '1', 'mil', 'rainy', 5, N, N, pd.NA)])
    out, report = R.serve(rows, ans, on=['i', 'crop'], clear=('Unit_sold',))
    assert out['Sale_response'].tolist() == ['gate-no-harvest-unfinished'] * 2 + ['gate-no']
    assert out[['Quantity_sold', 'Value_sold']].eq(0).all(axis=None) and out['Unit_sold'].isna().all()
    assert report['gate_no_rows'] == 3 and report['gate_no_unfinished_rows'] == 2
    # A zero to date is a zero in revenue, not a sale of unknown size.
    frame = out.assign(t='w').set_index('t', append=True).reorder_levels(['t', 'i', 'plot_id', 'crop'])
    revenue = gross_crop_revenue(frame)
    assert revenue['Gross_crop_revenue'].tolist() == [0, 0]
    assert not R.unknown_sale(frame).any()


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


def test_a_nullable_integer_key_with_a_missing_value_still_matches(R):
    """Malawi's crop code: ``Int64`` with an NA read '3.0' through numpy and matched
    no answer, silently (the key-format hazard of review F4)."""
    rows = pd.DataFrame({'i': ['a', 'a', 'b'], 'code': pd.array([3, pd.NA, 3], dtype='Int64'),
                         'tree': pd.array([False, False, True], dtype='boolean'),
                         'Quantity_sold': [N, N, N], 'Value_sold': [N, N, N]})
    keys = pd.DataFrame({'i': ['a'], 'code': pd.array([3], dtype='Int64'),
                         'tree': pd.array([False], dtype='boolean')})
    out, report = R.serve(rows, R.answers(keys, pd.array([False], dtype='boolean')),
                          on=['i', 'code', 'tree'])
    assert out['Sale_response'].fillna('NA').tolist() == ['gate-no', 'NA', 'NA']
    assert report['answers_without_row'] == {}


def test_serve_takes_a_frame_with_no_rows(R):
    rows = _rows([]).astype({'Quantity_sold': 'float64', 'Value_sold': 'float64'})
    out, report = R.serve(rows, _answers(R, [('a', 'mil', False, N, N)]), on=['i', 'crop'])
    assert len(out) == 0 and report['answers_without_row'] == {'gate-no': 1}


def test_serve_refuses_a_repeated_answer_key(R):
    rows = _rows([('a', '1', 'mil', 'rainy', 5, N, N, pd.NA)])
    ans = pd.DataFrame({'i': ['a', 'a'], 'crop': ['mil', 'mil'], 'response': ['gate-no', 'blank']})
    with pytest.raises(R.SaleResponseError):
        R.serve(rows, ans, on=['i', 'crop'])


# ---------------------------------------------------------------- D3

def _production(records):
    cols = ['t', 'i', 'plot_id', 'crop', 'Quantity', 'Quantity_sold', 'Value_sold', 'Sale_response']
    return pd.DataFrame(records, columns=cols).set_index(['t', 'i', 'plot_id', 'crop'])


KEY = '::gross_crop_revenue::lower-bound-beside-unknown-sale'

# (rows, what gross_crop_revenue says of the household, the rules it is reported under)
CASES = {
    # --- a zero that stays a zero
    'no': ([('1', 'mil', 5, 0, 0, 'gate-no')], 0, None),
    'no+blank0': ([('1', 'mil', 5, 0, 0, 'gate-no'),            # unanswered gate, NO harvest
                   ('1', 'riz', N, N, N, 'blank')], 0, None),
    'no+skip': ([('1', 'mil', 5, 0, 0, 'gate-no'),              # a documented skip is not a sale
                 ('1', 'riz', 5, N, N, 'not-asked')], 0, None),
    'unfinished': ([('1', 'mil', 5, 0, 0, 'gate-no-harvest-unfinished')], 0, None),
    'no+elsewhere': ([('1', 'mil', 5, 0, 0, 'gate-no'),         # the crop's sale is on another row
                      ('1', 'riz', 5, N, N, pd.NA),
                      ('Farm-level', 'riz', N, 0, 0, 'reported')], 0, None),
    'no+unharvested': ([('1', 'mil', 5, 0, 0, 'gate-no'),       # no record, and no harvest either
                        ('1', 'riz', 0, N, N, pd.NA), ('2', 'riz', N, N, N, pd.NA)], 0, None),
    # --- a zero beside a sale of unknown size: missing
    'no+yes': ([('1', 'mil', 5, 0, 0, 'gate-no'),
                ('1', 'riz', 5, N, N, 'gate-yes-blank')], None, 'gate-yes-blank'),
    'no+blank': ([('1', 'mil', 5, 0, 0, 'gate-no'),
                  ('1', 'riz', 5, N, N, 'blank')], None, 'blank-beside-harvest'),
    'no+coded': ([('1', 'mil', 5, 0, 0, 'gate-no'),
                  ('1', 'riz', 5, N, N, 'coded')], None, 'coded'),
    'no+qty': ([('1', 'mil', 5, 0, 0, 'gate-no'),
                ('1', 'riz', 5, 3, N, 'reported')], None, 'quantity-without-receipt'),
    'no+none': ([('1', 'mil', 5, 0, 0, 'gate-no'),
                 ('1', 'riz', 5, N, N, pd.NA)], None, 'harvest-without-sale-record'),
    'no+other-code': ([('1', 'mil', 5, 0, 0, 'gate-no'),        # one label, two crop codes: the No
                       ('2', 'mil', 5, N, N, pd.NA)],           # on one does not explain the other
                      None, 'harvest-without-sale-record'),
    'no+several': ([('1', 'mil', 5, 0, 0, 'gate-no'), ('1', 'riz', 5, N, N, 'coded'),
                    ('1', 'blé', 5, N, N, pd.NA), ('1', 'fonio', 5, N, N, 'gate-yes-blank')],
                   None, 'gate-yes-blank+coded+harvest-without-sale-record'),
    # --- a positive sum beside one: kept, a lower bound, marked
    'sale+yes': ([('1', 'mil', 5, 2, 100, 'reported'),
                  ('1', 'riz', 5, N, N, 'gate-yes-blank')], 100, 'gate-yes-blank'),
    'sale+blank': ([('1', 'mil', 5, 2, 100, 'reported'),
                    ('1', 'riz', 5, N, N, 'blank')], 100, 'blank-beside-harvest'),
    'sale+coded': ([('1', 'mil', 5, 2, 100, 'reported'),
                    ('1', 'riz', 5, N, N, 'coded')], 100, 'coded'),
    'sale+qty': ([('1', 'mil', 5, 2, 100, 'reported'),
                  ('1', 'riz', 5, 3, N, 'reported')], 100, 'quantity-without-receipt'),
    # --- a positive sum beside a harvest with no sale record only: kept, NOT marked
    #     (ruling of 2027-01-01: that rule never makes a lower bound)
    'sale+none': ([('1', 'mil', 5, 2, 100, 'reported'),
                   ('1', 'riz', 5, N, N, pd.NA)], 100, 'harvest-without-sale-record'),
    # --- a positive sum and nothing unknown: no mark
    'sale': ([('1', 'mil', 5, 2, 100, 'reported'), ('1', 'riz', 5, 0, 0, 'gate-no')], 100, None),
    'sale+elsewhere': ([('1', 'mil', 5, N, N, pd.NA),
                        ('Farm-level', 'mil', N, 2, 100, 'reported')], 100, None),
    # --- all missing: absent, as before
    'yes': ([('1', 'riz', 5, N, N, 'gate-yes-blank')], None, 'gate-yes-blank'),
}
D3 = [('w', i, *row) for i, (rows, _, _) in CASES.items() for row in rows]
LISTED = {i: v for i, (_, v, _) in CASES.items() if v is not None}
LOWER = {i: r for i, (_, v, r) in CASES.items() if v and r and r != 'harvest-without-sale-record'}
OMITTED = {i: r for i, (rows, v, r) in CASES.items()
           if v is None and any(row[4] == 0 for row in rows)}


def _tally(rules):
    out = {}
    for r in rules.values():
        out[r] = out.get(r, 0) + 1
    return out


def test_revenue_is_missing_beside_a_sale_of_unknown_size():
    revenue = gross_crop_revenue(_production(D3))
    assert revenue['Gross_crop_revenue'].droplevel('t').to_dict() == LISTED
    assert revenue.attrs['gross_crop_revenue_unknown'] == {
        'zero_omitted': {'w': len(OMITTED)}, 'positive_lower_bound': {'w': len(LOWER)},
        'rules': {'zero_omitted': {'w': _tally(OMITTED)},
                  'positive_lower_bound': {'w': _tally(LOWER)}}}


@pytest.mark.parametrize('household', sorted(CASES))
def test_each_rule_decides_its_own_household(R, household):
    """One household per rule: undo a rule and its household changes sides."""
    rows, value, rules = CASES[household]
    frame = _production([('w', household, *row) for row in rows])
    revenue = gross_crop_revenue(frame)
    assert revenue['Gross_crop_revenue'].tolist() == ([] if value is None else [value])
    got = [r for r in R.unknown_sale_rules(frame) if r is not None]
    assert '+'.join(sorted(set(got), key=R.UNKNOWN_RULES.index)) == (rules or '')
    assert R.unknown_sale(frame).sum() == len(got)
    if value is not None:
        assert revenue['Derivation'].fillna('').tolist() == [KEY if household in LOWER else '']


def test_a_lower_bound_is_marked_on_its_household(R):
    """Ruling of 2026-12-31: kept, and marked per household with a registered key."""
    revenue = gross_crop_revenue(_production(D3))
    assert R.LOWER_BOUND_KEY == KEY
    assert revenue['Derivation'].dtype == 'string'
    marked = revenue.index[revenue['Derivation'].notna()].get_level_values('i')
    assert set(marked) == set(LOWER) and revenue['Derivation'].dropna().eq(KEY).all()
    assert revenue.loc[revenue['Derivation'].notna(), 'Gross_crop_revenue'].gt(0).all()
    # No positive total is omitted: the sum and the positive households are the plain sum's.
    plain = gross_crop_revenue(_production(D3).drop(columns='Sale_response'))
    assert revenue['Gross_crop_revenue'].sum() == plain['Gross_crop_revenue'].sum()
    assert int(revenue['Gross_crop_revenue'].gt(0).sum()) == int(plain['Gross_crop_revenue'].gt(0).sum())
    assert list(plain.columns) == ['Gross_crop_revenue']


def test_the_key_is_registered_with_inputs(R):
    import importlib
    derivations = importlib.import_module('lsms_library.derivations')
    record = derivations.framework_records()[KEY]
    assert record['countries'] == ['Malawi', 'Mali']
    assert record.resolve('function') is gross_crop_revenue
    assert record.resolve('inputs') is R.lower_bound_inputs
    for country in record['countries']:
        assert KEY in derivations.records_for(country, 'gross_crop_revenue')
        assert KEY not in derivations.records_for(country, 'crop_production')
    assert KEY not in derivations.records_for('Uganda')


def test_a_wave_that_does_not_serve_the_marker_is_summed_as_before(R):
    """Every rule applies only in a country and wave where some row carries the
    marker (review G1): a country without it keeps its zeros and gets no key, alone
    or pooled with one that serves it.  ``Feature`` gives every country the column."""
    rows = [('w', 'h', '1', 'mil', 5, 0, 0, 'gate-no'), ('w', 'h', '1', 'riz', 5, N, N, pd.NA),
            ('x', 'h', '1', 'mil', 5, 0, 0, pd.NA), ('x', 'h', '1', 'riz', 5, N, N, pd.NA),
            ('x', 'g', '1', 'mil', 5, 2, 100, pd.NA), ('x', 'g', '1', 'riz', 5, N, N, pd.NA),
            ('x', 'q', '1', 'mil', 5, 0, 0, pd.NA), ('x', 'q', '1', 'riz', 5, 3, N, pd.NA),
            ('x', 'p', '1', 'mil', 5, 2, 100, pd.NA), ('x', 'p', '1', 'riz', 5, 3, N, pd.NA)]
    alone = {('x', 'g'): 100, ('x', 'h'): 0, ('x', 'p'): 100, ('x', 'q'): 0}
    revenue = gross_crop_revenue(_production(rows))
    assert revenue['Gross_crop_revenue'].to_dict() == alone
    assert revenue['Derivation'].isna().all()
    assert not R.unknown_sale(_production(rows[2:])).any()
    other = [('w', *row[1:]) for row in rows[2:]]
    pooled = pd.concat({'A': _production(rows[:2]), 'B': _production(other)}, names=['country'])
    got = gross_crop_revenue(pooled)
    assert got['Gross_crop_revenue'].to_dict() == {('B', 'w', i): v for (_, i), v in alone.items()}
    assert got['Derivation'].isna().all()
    # ... and the same wave of an adopter does apply them.
    adopter = gross_crop_revenue(_production([('w', *row[1:]) for row in rows]))
    assert adopter['Gross_crop_revenue'].droplevel('t').to_dict() == {'g': 100, 'p': 100}
    # g holds only a harvest with no sale record (no lower bound); p a sold quantity too.
    assert adopter['Derivation'].notna().droplevel('t').to_dict() == {'g': False, 'p': True}


def test_a_harvest_with_no_sale_record_never_makes_a_lower_bound(R, monkeypatch):
    """Ruling of 2027-01-01 (review G2, option b): a harvest with no sale record
    makes a ZERO missing and never marks a positive sum.  The rules that mark one
    are one tuple, ``LOWER_BOUND_RULES``; with the rule put back in it (option a,
    as first built) exactly the household whose only unknown is that rule is marked."""
    assert R.LOWER_BOUND_RULES == tuple(r for r in R.UNKNOWN_RULES if r != R.UNKNOWN_NO_RECORD)
    frame = _production(D3 + [('w', 'sale+none+yes', '1', 'mil', 5, 2, 100, 'reported'),
                              ('w', 'sale+none+yes', '1', 'riz', 5, N, N, pd.NA),
                              ('w', 'sale+none+yes', '1', 'blé', 5, N, N, 'gate-yes-blank')])
    built = gross_crop_revenue(frame)
    marked = lambda r: set(r.index[r['Derivation'].notna()].get_level_values('i'))  # noqa: E731
    assert 'sale+none' in built.index.get_level_values('i') and 'sale+none' not in marked(built)
    assert 'sale+none+yes' in marked(built) and 'no+none' not in built.index.get_level_values('i')
    rules = built.attrs['gross_crop_revenue_unknown']['rules']
    assert 'harvest-without-sale-record' not in rules['positive_lower_bound']['w']
    assert rules['positive_lower_bound']['w']['gate-yes-blank'] >= 1
    assert rules['zero_omitted']['w']['harvest-without-sale-record'] == _tally(OMITTED)['harvest-without-sale-record']
    monkeypatch.setattr(R, 'LOWER_BOUND_RULES', R.UNKNOWN_RULES)
    option_a = gross_crop_revenue(frame)
    pd.testing.assert_series_equal(built['Gross_crop_revenue'], option_a['Gross_crop_revenue'])
    assert marked(option_a) - marked(built) == {'sale+none'}
    assert (option_a.attrs['gross_crop_revenue_unknown']['rules']['zero_omitted']
            == rules['zero_omitted'])


def test_the_households_left_out_are_a_registered_deletion(R):
    """Review G3: a household left out has no row to carry a key, so the registry
    entry is a deletion (``rows: 0``) whose inputs return its sale rows."""
    import importlib
    derivations = importlib.import_module('lsms_library.derivations')
    record = derivations.framework_records()[R.OMITTED_KEY]
    assert record['rows'] == 0 and record['countries'] == ['Malawi', 'Mali']
    assert record.resolve('inputs') is R.omitted_inputs


def test_the_rules_are_read_by_no_build(R):
    """classify / answers / serve never name a revenue rule, so an edit to one moves no cache."""
    import inspect
    for f in (R.classify, R.answers, R.serve):
        source = inspect.getsource(f)
        assert 'UNKNOWN' not in source and 'unknown_sale' not in source and 'LOWER_BOUND' not in source
    assert not any(hasattr(R, name) for name in (
        'UNKNOWN_CODED', 'UNKNOWN_QUANTITY_WITHOUT_RECEIPT', 'UNKNOWN_BLANK_NEEDS_HARVEST',
        'UNKNOWN_HARVEST_WITHOUT_SALE_RECORD', 'OMIT_POSITIVE_BESIDE_UNKNOWN'))


def test_a_sale_the_table_does_not_serve_is_unknown_where_a_country_marks_it(R):
    """No country writes ``Sale_unserved`` yet (Malawi's dry season awaits a ruling)."""
    frame = _production([('w', 'h', '1', 'mil', 5, 0, 0, 'gate-no')])
    assert len(gross_crop_revenue(frame)) == 1
    assert len(gross_crop_revenue(frame.assign(**{R.UNSERVED_SALE_COLUMN: [False]}))) == 1
    marked = _production([('w', 'h', '1', 'mil', 5, 0, 0, 'gate-no'), ('w', 'h', '2', 'riz', N, N, N, pd.NA)])
    assert len(gross_crop_revenue(marked.assign(**{R.UNSERVED_SALE_COLUMN: [False, True]}))) == 0


def test_revenue_by_crop_keeps_each_crops_own_zero():
    by_crop = gross_crop_revenue(_production(D3), by='j')
    revenue = by_crop['Gross_crop_revenue']
    assert revenue.loc[('w', 'no+yes', 'mil')] == 0
    assert ('w', 'no+yes', 'riz') not in revenue.index
    assert revenue.loc[('w', 'sale+yes', 'mil')] == 100
    # By crop, the unknown sale is on another crop: no group is a lower bound here.
    assert by_crop['Derivation'].isna().all()


def test_revenue_without_the_marker_is_the_plain_sum():
    frame = _production(D3)
    plain = gross_crop_revenue(frame.drop(columns='Sale_response'))
    assert len(plain) == len(LISTED) + len(OMITTED)
    assert 'gross_crop_revenue_unknown' not in plain.attrs and 'Derivation' not in plain
    # Only zeros are removed: the total and the positive households do not move.
    marked = gross_crop_revenue(frame)
    assert marked['Gross_crop_revenue'].sum() == plain['Gross_crop_revenue'].sum()
    assert set(marked.index) <= set(plain.index)
    # Another value column is summed as it always was.
    other = gross_crop_revenue(frame.assign(Value_harvested=frame['Value_sold']), value_col='Value_harvested')
    assert len(other) == len(plain) and 'gross_crop_revenue_unknown' not in other.attrs
    assert list(other.columns) == ['Gross_crop_revenue']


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


# ---------------------------------------------------------------- cache (review F1)

def _framework_fingerprints():
    from lsms_library import _build_registry as registry
    from lsms_library.paths import countries_root
    registry.clear_caches()
    root = countries_root()
    return {p.parent.parent.name: registry.framework_imports_fingerprint(
        tuple(sorted(str(q) for q in p.parent.glob('*.py'))))
        for p in sorted(root.glob('*/_/data_scheme.yml'))}


#: The countries that serve ``Sale_response``.  Add a country here when it adopts it.
ADOPTERS = ['Malawi', 'Mali']


@pytest.mark.parametrize('probe', ['statement in serve', 'statement in classify', 'spelling'])
def test_an_edit_to_the_helper_moves_every_adopters_cache_and_no_other(R, monkeypatch, probe):
    """A country follows an edit here only through a FUNCTION it imports by name.
    Malawi used to import the module and read its constants, and none of three probe
    edits moved any of its hashes (review F1): a warm Malawi parquet would have kept
    an old spelling while ``gross_crop_revenue`` compared against the new one."""
    import inspect
    from lsms_library import _build_registry as registry
    before = _framework_fingerprints()
    if probe == 'spelling':
        monkeypatch.setattr(R, 'GATE_NO', 'gate-nope')
    else:
        target = R.serve if probe.endswith('serve') else R.classify
        real = inspect.getsource
        monkeypatch.setattr(inspect, 'getsource',
                            lambda obj: (real(obj) + '\n_gh2847_probe = 1\n'
                                         if inspect.unwrap(obj) is target else real(obj)))
    after = _framework_fingerprints()
    registry.clear_caches()
    assert sorted(n for n in before if before[n] != after[n]) == ADOPTERS


@pytest.mark.parametrize('probe', ['statement in unknown_sale_rules', 'statement in lower_bound_inputs',
                                   'rule spelling', 'key spelling'])
def test_an_edit_to_the_revenue_rules_moves_no_cache(R, monkeypatch, probe):
    """The rules of what a sale of unknown size is are read by ``gross_crop_revenue``
    when it is called, never by a build: editing them re-warms nobody."""
    import inspect
    from lsms_library import _build_registry as registry
    before = _framework_fingerprints()
    if probe == 'rule spelling':
        monkeypatch.setattr(R, 'UNKNOWN_NO_RECORD', 'no-record')
        monkeypatch.setattr(R, 'UNKNOWN_RULES', R.UNKNOWN_RULES[:4] + ('no-record', 'unserved'))
    elif probe == 'key spelling':
        monkeypatch.setattr(R, 'LOWER_BOUND_KEY', '::gross_crop_revenue::probe')
    else:
        target = R.unknown_sale_rules if 'unknown' in probe else R.lower_bound_inputs
        real = inspect.getsource
        monkeypatch.setattr(inspect, 'getsource',
                            lambda obj: (real(obj) + '\n_gh2847_probe = 1\n'
                                         if inspect.unwrap(obj) is target else real(obj)))
    after = _framework_fingerprints()
    registry.clear_caches()
    assert before == after
