"""Synthetic checks for the separate Nigerian receipt questions."""

from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, Feature, convert
from lsms_library.countries.Nigeria._ import nigeria_transfers as tr
from lsms_library.currency import _monetary_columns


def _form(t, *records):
    return pd.DataFrame(records).assign(t=t, i='home').set_index(['t', 'i'])


def _w1(*records):
    fields = dict.fromkeys(['s6q1', 's6q2', 's6q3', 's6q4', 's6q5', 's6q6',
                            's6q8', 's6q9', 's6q10', 's6q11'])
    return _form('2011Q1', *(fields | {'indiv': n} | x for n, x in enumerate(records, 1)))


def test_registry_and_monetary_scope():
    c = Country('Nigeria', preload_panel_ids=False)
    assert 'Nigeria' in Feature('private_transfers').countries
    rule = c.derivations('private_transfers')[tr.GATE_ZERO]
    assert rule['columns'] == ['Cash', 'InKind']
    assert 'modelling-choice' in rule.bases
    assert rule['rows'] == {'Response': 'gate-no'}
    for key in ['function', 'inputs']:
        assert Path(rule.resolve(key).__code__.co_filename).resolve() == Path(tr.__file__).resolve()
    # The shared vocabulary also covers other surveys' split components.
    registered = _monetary_columns('private_transfers', 'Nigeria')
    declared = c.resources['Data Scheme']['private_transfers']
    assert 'ForeignAmount' in declared and 'ForeignAmount' not in registered
    assert registered.intersection(declared) == {'Cash', 'InKind'}


def test_skips_blanks_zeros_and_conflicting_answers():
    raw = _w1(
        dict(s6q1=2), {}, dict(s6q1=1, s6q2=2, s6q6=2),
        dict(s6q1=1, s6q2=1, s6q6=2), dict(s6q1=1, s6q2=1, s6q3=0, s6q4=0),
        dict(s6q1=1, s6q2=2, s6q3=35, s6q6=1, s6q8=9), dict(s6q1=1, s6q9=3),
    )
    table = tr.private_transfers(raw)
    assert table.index.names == tr.INDEX and table.index.is_unique
    cash = table.xs('cash', level='asked')
    goods = table.xs('in_kind', level='asked')
    assert cash.InKind.isna().all() and goods.Cash.isna().all()
    assert cash.Response.tolist() == [
        'gate-no', 'blank', 'contradicts-gate', 'gate-yes-blank',
        'contradicts-gate', 'contradicts-gate', 'blank']
    assert goods.Response.tolist() == [
        'gate-no', 'blank', 'contradicts-gate', 'gate-no', 'blank', 'reported', 'reported']
    assert cash.Routing.tolist()[:2] == ['skipped-after-no', 'overall-blank']
    assert pd.isna(cash.Received.iloc[0]) and not cash.OverallReceived.iloc[0]
    assert cash.Cash.dropna().tolist() == [0, 0, 35]
    assert goods.InKind.dropna().tolist() == [0, 0, 9]
    assert cash.Derivation.notna().sum() == 1 and goods.Derivation.notna().sum() == 2
    assert pd.isna(goods.Received.iloc[-1]) and goods.ForeignAmount.iloc[-1] == 3


def test_the_foreign_statement_stays_outside_ngn_and_fx():
    raw = _w1(
        dict(s6q1=1, s6q2=1, s6q3=90, s6q4=2, s6q5=1,
             s6q6=1, s6q8=60, s6q9=3, s6q10=2, s6q11=6),
        dict(s6q1=1, s6q2=1, s6q3=0, s6q4=5, s6q5=4),
        dict(s6q1=1, s6q2=1, s6q5=3),
    )
    table = tr.private_transfers(raw)
    cash = table.xs('cash', level='asked')
    assert cash.ForeignAmount.dropna().tolist() == [2, 5]
    assert cash.ForeignCurrency.tolist() == ['USD', pd.NA, 'GBP']
    assert cash.AmountCurrencyCode.tolist() == [1, 4, 3]
    assert cash.Response.tolist() == ['reported', 'reported', 'gate-yes-blank']
    assert table.Channels.dropna().tolist() == ['Other']
    assert table.ForeignCurrency.dropna().tolist() == ['USD', 'GBP', 'EUR']
    native = table.assign(currency='NGN').set_index('currency', append=True)
    fx = convert(native, 'FX', country='Nigeria', interview_dates={})
    assert set(fx.index.get_level_values('currency')) == {'FX'}
    assert fx.Cash.iloc[0] < 90 and fx.InKind.dropna().iloc[0] < 60
    pd.testing.assert_frame_equal(fx.droplevel('currency').drop(columns=['Cash', 'InKind']),
                                  table.drop(columns=['Cash', 'InKind']), check_exact=True)


def test_multiple_delivery_channels_do_not_repeat_a_payment():
    raw = dict(indiv=1, s6q2=1, s6q4a=85, s6q4b=4, s6q5=1, s6q8a=10, s6q8b=3,
               s6q11=1, s6q12=50, s6q13=5, s6q15=2, s6q17=None,
               s6q1__1=1, s6q1__2=1, s6q1__3=1, s6q1__4=0)
    raw.update({f's6q4c__{k}': int(k in [1, 8]) for k in range(1, 12)})
    raw.update({f's6q9__{k}': int(k in [5, 11]) for k in [1, 2, 3, 4, 5, 10, 11]})
    rows = tr.private_transfers(_form('2019Q1', raw))
    assert len(rows) == 4 and rows.Cash.dropna().tolist() == [85, 50]
    assert rows.ForeignAmount.dropna().tolist() == [10]
    assert rows.ForeignCurrency.dropna().tolist() == ['GBP']
    assert rows.ChannelCodes.dropna().tolist() == ['1,8', '5,11', '5']
    assert rows.Channels.iloc[2] == 'Association or religious organization'
    assert 'SenderRelationCode' not in rows
    raw['s6q1__1'] = 0
    with pytest.raises(tr.NigeriaTransferError):
        tr.private_transfers(_form('2019Q1', raw))


def test_same_town_questions_have_no_recipient_and_exclude_other_income():
    people = dict(indiv=1, s1eq1__1=2, s1eq1__2=2, s1eq1__3=1, s1eq1__4=2,
                  s1eq3=None, s1eq6=None, s1eq8=51, s1eq10=None)
    raw = _form('2023Q3', people, dict(Sec13__id=101, s13q1=1, s13q2=999),
                dict(Sec13__id=105, s13q1=1, s13q2=11), dict(Sec13__id=106))
    result = tr.private_transfers(raw)
    town = result.xs('same-town', level='transfer_obs')
    assert len(result) == 6 and len(town) == 2 and town.Recipient.isna().all()
    assert town.Response.tolist() == ['reported', 'blank']
    assert town.Cash.dropna().tolist() == [11] and town.InKind.isna().all()
    assert result.xs('person-1-domestic', level='transfer_obs').Cash.dropna().tolist() == [51]


def test_invalid_gate_and_repeated_key_fail():
    with pytest.raises(tr.NigeriaTransferError):
        tr.private_transfers(_w1(dict(s6q1=9)))
    raw = _w1(dict(s6q1=2))
    with pytest.raises(tr.NigeriaTransferError):
        tr.private_transfers(pd.concat([raw, raw]))
