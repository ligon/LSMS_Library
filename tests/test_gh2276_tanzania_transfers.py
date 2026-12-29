"""Synthetic receipts for Tanzania's split and joint questionnaires."""

from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.conversion import _load_factors
from lsms_library.countries.Tanzania._ import tanzania_transfers as tr
from lsms_library.currency import _monetary_columns
from lsms_library.local_tools import scan_script_data_refs
from lsms_library.paths import countries_root


def upd(n, gates, details):
    cols1, cols2 = tr.source_columns('2008-15')
    key = {'round': n, 'UPHI': 10, 'r_hhid': 'H'}
    q1 = pd.DataFrame([dict.fromkeys(cols1) | key | g for g in gates])
    q2 = pd.DataFrame([dict.fromkeys(cols2) | key | d for d in details])
    return q1, q2


def test_questionnaire_coverage_and_registered_gate():
    country = ll.Country('Tanzania', preload_panel_ids=False)
    assert 'Tanzania' in ll.Feature('private_transfers').countries
    record = country.derivations('private_transfers')[tr.GATE_ZERO]
    assert record['waves'] == ['2010-11', '2012-13', '2014-15', '2019-20', '2020-21']
    assert record['columns'] == ['Cash', 'InKind']
    assert 'modelling-choice' in record.bases
    for kind, name in [('function', 'transfer_responses'), ('inputs', 'inputs_gate_zero')]:
        function = record.resolve(kind)
        assert function.__name__ == name
        assert Path(function.__code__.co_filename).resolve() == Path(tr.__file__).resolve()
    assert {'Cash', 'InKind', 'Combined'} <= _monetary_columns('private_transfers', 'Tanzania')
    assert tr.inputs_gate_zero(wave='2008-09').empty


@pytest.mark.parametrize('folder, prefix', [
    ('2008-15', 'upd4_hh_q'), ('2019-20', 'HH_SEC_Q'), ('2020-21', 'hh_sec_q'),
])
def test_both_literal_sources_are_hashed(folder, prefix):
    path = countries_root() / 'Tanzania' / folder / '_' / 'private_transfers.py'
    assert set(scan_script_data_refs(path)) == {
        f'../Data/{prefix}1.dta', f'../Data/{prefix}2.dta', 'private_transfers.parquet'}


def test_r2_distinguish_domestic_total_cash_sender_and_foreign_goods():
    q1, q2 = upd(2, [dict(hq_08=30, hq_16=1, hq_17=1)],
                 [dict(hq_19=4, hq_23=11, hq_27=60, hq_30=20, hq_31=11, sourceid=3)])
    result = tr.private_transfers(q1, q2, '2008-15').reset_index().set_index('asked')
    home, cash, goods = result.loc['any'], result.loc['cash'], result.loc['in_kind']
    assert result.Response.eq('reported').all()
    assert home.Origin == 'domestic' and home.Combined == 30 and pd.isna(home.Received)
    assert 'combined' in home.Scope and pd.isna(home.Cash) and pd.isna(home.InKind)
    assert cash.Origin == goods.Origin == 'abroad'
    assert cash.OriginCode == goods.OriginCode == 11
    assert cash.OriginAmbiguous and not goods.OriginAmbiguous
    assert cash.transfer_obs == 'sender-3' and cash.SenderRelationCode == 4
    assert goods.transfer_obs == 'household' and pd.isna(goods.SenderRelationCode)
    assert cash.Cash == 60 and pd.isna(cash.InKind)
    assert goods.InKind == 20 and pd.isna(goods.Cash)
    assert pd.isna(cash.Combined) and pd.isna(goods.Combined)


def test_only_explicit_component_no_derives_a_zero():
    q1, q2 = upd(2, [dict(hq_08=0, hq_16=2), dict(r_hhid='B', hq_17=2)],
                 [{}, dict(r_hhid='B')])
    result = tr.private_transfers(q1, q2, '2008-15').reset_index()
    derived = result.loc[result.Response.eq('gate-no')].set_index('asked')
    assert len(derived) == 2 and derived.Derivation.eq(tr.GATE_ZERO).all()
    assert derived.loc['cash', 'Cash'] == derived.loc['in_kind', 'InKind'] == 0
    assert pd.isna(derived.loc['cash', 'InKind']) and pd.isna(derived.loc['in_kind', 'Cash'])
    assert result.Response.value_counts().to_dict() == {'blank': 3, 'gate-no': 2, 'reported': 1}
    assert result.loc[result.Combined.eq(0), 'Derivation'].isna().all()


def test_projected_uphi_repeats_require_agreement_and_full_sender_lists():
    lines = [dict(sourceid=1, hq_27=12, hq_23=26), dict(sourceid=2, hq_30=14, hq_23=71)]
    q1, q2 = upd(3, [dict(hq_15=1), dict(UPHI=11, hq_15=1)],
                 lines + [dict(d, UPHI=11) for d in lines])
    table = tr.private_transfers(q1, q2, '2008-15').reset_index().set_index('transfer_obs')
    assert len(table) == 2 and not table.Repeated.any()
    assert table.loc['sender-1', 'Cash'] == 12 and pd.isna(table.loc['sender-1', 'InKind'])
    assert table.loc['sender-2', 'InKind'] == 14 and pd.isna(table.loc['sender-2', 'Cash'])
    assert table.loc['sender-1', 'Origin'] == 'domestic'
    assert table.loc['sender-2', 'Origin'] == 'abroad'
    for bad in [q2.iloc[:-1], q2.iloc[:2], pd.concat([q2, q2.iloc[:1]]),
                q2.assign(hq_27=[12, None, 13, None]), q2.assign(hq_23=[26, 71, 26, None])]:
        with pytest.raises(tr.TanzaniaTransferError):
            tr.private_transfers(q1, bad, '2008-15')
    with pytest.raises(tr.TanzaniaTransferError):
        tr.private_transfers(q1.assign(hq_15=[1, 2]), q2, '2008-15')


@pytest.mark.parametrize('gate, cash, goods, expected', [
    (1, 0, 0, 'contradicts-gate'), (1, None, None, 'gate-yes-blank'),
    (1, 0, None, 'reported'), (2, 8, None, 'contradicts-gate'),
    (2, 0, 3, 'contradicts-gate'), (2, None, None, 'gate-no'),
    (None, None, None, 'blank'), (None, 2, 3, 'reported'),
])
def test_joint_gate_keeps_every_written_answer(gate, cash, goods, expected):
    q1, q2 = upd(4, [dict(hq_15=gate)], [dict(hq_27=cash, hq_30=goods)])
    row = tr.private_transfers(q1, q2, '2008-15').iloc[0]
    assert row.Response == expected
    if expected == 'gate-no':
        assert row.Cash == row.InKind == 0 and row.Derivation == tr.GATE_ZERO
    else:
        assert pd.isna(row.Derivation)
        assert (pd.isna(row.Cash) if cash is None else row.Cash == cash)
        assert (pd.isna(row.InKind) if goods is None else row.InKind == goods)


def test_no_with_sender_evidence_is_not_a_plain_no():
    q1, q2 = upd(4, [dict(hq_15=2)], [dict(sourceid=1)])
    row = tr.private_transfers(q1, q2, '2008-15').iloc[0]
    assert row.Response == 'contradicts-gate' and pd.isna(row.Derivation)
    assert pd.isna(row.Cash) and pd.isna(row.InKind)


def test_modern_repeated_gate_and_institution():
    q1 = pd.DataFrame([dict(y5_hhid='A', hh_q14=1)])
    q2 = pd.DataFrame([dict(y5_hhid='A', hh_q14=1, hh_q16=12, hh_q20='51',
                            hh_q23=30, hh_q26=0, sourceid='2')])
    row = tr.private_transfers(q1, q2, '2020-21').iloc[0]
    assert row.InstitutionalSender and row.SenderRelationCode == 12
    assert row.Origin == 'domestic' and row.Cash == 30 and row.InKind == 0
    assert row.Question == 'hh_sec_q1.hh_q14'
    with pytest.raises(tr.TanzaniaTransferError):
        tr.private_transfers(q1, q2.assign(hh_q14=2), '2020-21')


@pytest.mark.parametrize('bad', [
    dict(sourceid=0), dict(sourceid=1.1), dict(hq_27=-1), dict(hq_30=-2),
    dict(hq_23=30), dict(hq_19=12), dict(hq_31=9), dict(r_hhid=' '), dict(UPHI=None),
])
def test_refuse_unusable_or_inconsistent_sources(bad):
    q1, q2 = upd(4, [dict(hq_15=1)], [bad])
    with pytest.raises(tr.TanzaniaTransferError):
        tr.private_transfers(q1, q2, '2008-15')


@pytest.mark.parametrize('basis', ['FX', 'PPP-2017'])
def test_combined_is_converted_once_and_never_split(basis):
    q1, q2 = upd(2, [dict(hq_08=150, hq_16=1, hq_17=2)],
                 [dict(hq_27=7, sourceid=1, hq_23=61)])
    raw = tr.private_transfers(q1, q2, '2008-15').assign(currency='TZS')
    result = ll.convert(raw, basis, country='Tanzania', interview_dates={})
    factors = _load_factors()
    rate = factors.loc[(factors.Country == 'Tanzania') & (factors._date <= '2010-01-01'), basis].iloc[-1]
    assert rate > 0 and rate != 1
    assert result.currency.eq(basis).all()
    assert result.Combined.dropna().tolist() == pytest.approx([150 / rate])
    assert result.Cash.dropna().tolist() == pytest.approx([7 / rate])
    assert result.InKind.dropna().tolist() == [0]
    keep = raw.columns.difference(['Cash', 'InKind', 'Combined', 'currency'])
    pd.testing.assert_frame_equal(result[keep], raw[keep], check_exact=True)
