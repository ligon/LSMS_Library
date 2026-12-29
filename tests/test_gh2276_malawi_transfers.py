"""Question levels, conflicting gates and incomplete amounts in Malawi."""
import pandas as pd
import pytest

from lsms_library.countries.Malawi._ import malawi_transfers as tr


def _sections(*children, wave='2010-11', gifts=None):
    old = wave <= '2013-14'
    gate = 'o00' if old else 'o0a'
    place = 'o07b' if old else 'o07a'
    if gifts is None:
        gifts = [{}, {}, {}]
    rows = [dict({'p0a': k, 'p01': 2}, **answers)
            for k, answers in enumerate(gifts, 101)]
    rows.extend({gate: 1, **child} for child in children)
    fields = ['p0a', 'p01', 'p02', 'p03a', 'p03b', 'p03c', 'o0b', gate, place,
              'o11', 'o12', 'o13', 'o14', 'o15', 'o16', 'o17']
    if not old:
        fields.extend(['o14_2', 'o14_4a'])
    if wave >= '2019-20':
        fields.append('p01_1')
    return pd.DataFrame(rows, columns=fields, dtype='float64').assign(
        t=wave, i='household').set_index(['t', 'i'])


def test_joint_2004_question_keeps_reported_zero_in_an_incomplete_sum():
    raw = pd.DataFrame([
        [1, None, None, None],
        [1, 5, 0, None],
        [1, None, 4, 2],
        [2, None, None, None],
        [None, None, None, None],
    ], columns=['x01', 'x02', 'x03', 'x04'], dtype='Float64')
    raw = raw.assign(t='2004-05', i=list('abcde')).set_index(['t', 'i'])
    data = tr.private_transfers(raw).reset_index()
    assert data.asked.eq('any').all()
    assert data.Response.tolist() == ['gate-yes-blank', 'reported', 'reported', 'gate-no', 'blank']
    assert data.PartialAmount.tolist() == [False, True, False, False, False]
    assert data.InKind.fillna(-1).tolist() == [-1, 0, 6, 0, -1]
    assert data.Food.fillna(-1).tolist() == [-1, 0, 4, 0, -1]
    assert data.NonFood.fillna(-1).tolist() == [-1, -1, 2, 0, -1]
    assert data.Cash.fillna(-1).tolist() == [-1, 5, -1, 0, -1]


def test_place_sums_and_negative_eligibility_are_distinct():
    raw = _sections({'o00': 2}, gifts=[
        {'p01': 1, 'p03a': 5, 'p03c': 2},
        {'p01': 1, 'p02': 8, 'p03a': 0, 'p03b': 0, 'p03c': 0},
        {'p01': 2, 'p03a': 0, 'p03b': 2, 'p03c': 0},
    ])
    data = tr.private_transfers(raw).reset_index().set_index('transfer_obs')
    assert data.loc['101', 'Cash'] == 7 and data.loc['101', 'PartialAmount']
    assert data.loc['102', 'Food'] == 0
    assert data.loc['103', 'NonFood'] == 2
    assert data.SplitStatus.dropna().tolist() == ['partial', 'differs', 'no-total']
    assert data.loc[['102', '103'], 'Response'].eq('contradicts-gate').all()
    skip = data.loc['children']
    assert not skip.ChildScreen and pd.isna(skip.Received)
    assert skip.Routing == 'skipped-after-no'
    assert skip[['Cash', 'Food', 'NonFood', 'InKind', 'Derivation']].isna().all()


def test_annual_before_monthly_and_no_nonbank_substitution(monkeypatch):
    monkeypatch.setattr(tr, '_DROP_REFRESH', lambda df: df)
    raw = _sections(
        {'o0b': 1, 'o11': 1, 'o12': 6, 'o13': 12, 'o14': 0, 'o15': 2, 'o16': 6},
        {'o0b': 2, 'o11': 1, 'o12': 6, 'o13': 12, 'o15': 1, 'o17': 4},
        {'o0b': 3, 'o11': 1, 'o14_2': 1, 'o14_4a': 9},
        {'o0b': 4, 'o11': 2, 'o14_4a': 7},
        wave='2024-25')
    data = tr.private_transfers(raw)
    cash = data.xs('cash', level='asked').loc[lambda d: d.ChildScreen.notna()]
    goods = data.xs('in_kind', level='asked')
    assert cash.Cash.fillna(-1).tolist() == [0, 12, -1, -1]
    assert cash.BothPeriods.tolist() == [True, False, False, False]
    assert cash.AmountPeriod.fillna('').tolist() == ['12 months', 'Month', '', '']
    assert cash.Response.tolist() == [
        'contradicts-gate', 'reported', 'gate-yes-blank', 'contradicts-gate']
    assert cash.NonbankConflict.sum() == 1
    assert cash.iloc[0].Frequency == 'Month' and goods.iloc[0].Frequency == 'Sporadic'
    assert goods.InKind.fillna(-1).tolist() == [0, 4, -1, -1]
    assert goods.Cash.isna().all()


def test_child_details_after_no_and_out_of_list_codes():
    data = tr.private_transfers(_sections(
        {'o00': 2, 'o11': 8, 'o14': 10, 'o15': 1, 'o17': 3},
        wave='2013-14'))
    child = data.loc[data.ChildScreen.notna()]
    assert len(child) == 2 and child.ChildScreenConflict.all()
    assert child.LineFromOrder.all()
    assert child.index.get_level_values('transfer_obs').unique().tolist() == ['child-row-1']
    assert pd.isna(child.iloc[0].Received) and child.iloc[0].Cash == 10
    assert child.iloc[0].Routing == 'unrecognized' and child.iloc[1].InKind == 3
    assert child.iloc[0].Response == 'reported'


def test_missing_gate_preserves_zero_and_distinguishes_absent_amount():
    data = tr.private_transfers(_sections(
        {'o00': 1, 'o11': None, 'o14': None, 'o15': None, 'o17': 0}))
    child = data.loc[data.ChildScreen.notna()]
    assert len(child) == 2 and child.Received.isna().all()
    assert child.Routing.eq('unanswered').all()
    assert child.xs('cash', level='asked').Response.item() == 'blank'
    goods = child.xs('in_kind', level='asked')
    assert goods.Response.item() == 'reported' and goods.InKind.item() == 0


def test_child_cash_before_the_child_questions():
    data = tr.inputs_child_cash('2004-05')
    assert data.empty
    assert data.index.names == ['t', 'i', 'asked', 'transfer_obs']
    assert str(data.Selected.dtype) == 'boolean'


def test_fail_on_an_absent_section_or_a_duplicate_child():
    sections = _sections({'o0b': 1}, {'o0b': 1})
    unlinked = _sections({'o0b': 1}, {'o00': None, 'o11': 1, 'o14': 5})
    modern = _sections({'o11': 2}, wave='2016-17')
    for malformed in (sections.iloc[:3], sections.drop(columns='p03a'), sections,
                      unlinked, modern.drop(columns='o14_4a')):
        with pytest.raises(tr.MalawiTransferError):
            tr.private_transfers(malformed)
