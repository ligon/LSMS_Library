"""Reconcile all Malawi incoming transfer questions with the source (GH #2276)."""
import pandas as pd
import pytest

import lsms_library as ll

pytestmark = pytest.mark.requires_s3

# All questions, child cash questions, affirmative cash gates lacking both amounts.
EXPECTED = {
    '2004-05': (11280, 0, 0),
    '2010-11': (67612, 11222, 11),
    '2013-14': (21908, 3599, 11),
    '2016-17': (85020, 15321, 0),
    '2019-20': (85371, 16311, 0),
    '2024-25': (88118, 17379, 991),
}
AMOUNTS = ['Cash', 'Food', 'NonFood', 'InKind', 'AmountRural', 'AmountUrban', 'AmountAbroad']
KEY = 'Malawi::private_transfers::'
INDEX = ['t', 'i', 'asked', 'transfer_obs']


@pytest.fixture(scope='module')
def tables():
    country = ll.Country('Malawi')
    return country, country.private_transfers()


def _same_amounts(left, right):
    return left.astype('Float64').equals(right.astype('Float64'))


@pytest.mark.parametrize('wave', EXPECTED)
def test_replay_all_amounts_including_zeros_and_missing_answers(tables, wave):
    country, data = tables
    served = data.xs(wave, level='t', drop_level=False).droplevel('v').reorder_levels(INDEX)
    raw = country.derivation_inputs(KEY + 'gate-zero', wave=wave)
    assert raw.index.is_unique and len(raw) == len(served) == EXPECTED[wave][0]
    assert served.index.isin(raw.index).all()
    raw = raw.reindex(served.index)
    zero = raw.Selected
    assert zero.eq(served.Response.eq('gate-no')).all()
    assert zero.eq(served.Derivation.eq(KEY + 'gate-zero').fillna(False)).all()
    if wave == '2004-05':
        assert zero.eq(raw.x01.eq(2)).all()
        for name, col in [('Cash', 'x02'), ('Food', 'x03'), ('NonFood', 'x04')]:
            assert _same_amounts(served[name], raw[col].mask(zero, 0))
        parts = raw[['x03', 'x04']]
        assert _same_amounts(served.InKind, parts.sum(axis=1, min_count=1).mask(zero, 0))
        assert served.PartialAmount.eq(parts.notna().sum(axis=1).eq(1)).all()
        return

    gift = raw.hh_p0a.notna()
    parts = raw[['hh_p03a', 'hh_p03b', 'hh_p03c']]
    for name, col in zip(AMOUNTS[-3:], parts):
        assert _same_amounts(served[name], parts[col])
    total = parts.sum(axis=1, min_count=1)
    assert served.PartialAmount.eq(total.notna() & parts.isna().any(axis=1)).all()
    assert zero[gift].eq((raw.hh_p01.eq(2) & total.isna() & raw.hh_p02.isna())[gift]).all()
    for code, name in [(101, 'Cash'), (102, 'Food'), (103, 'NonFood')]:
        amounts = total.mask(zero, 0).where(raw.hh_p0a.eq(code))
        assert _same_amounts(served.loc[gift, name], amounts[gift])
    child = served.index.get_level_values('transfer_obs').str.startswith('child-')
    asked = served.index.get_level_values('asked')
    cash = child & (asked == 'cash')
    goods = child & (asked == 'in_kind')
    annual = raw.hh_o14
    monthly = raw.hh_o13
    unknown = raw.hh_o11.eq(1) & annual.isna() & monthly.isna()
    assert (cash.sum(), unknown[cash].sum()) == EXPECTED[wave][1:]
    assert _same_amounts(served.loc[cash, 'Cash'], annual.fillna(monthly).mask(zero, 0)[cash])
    assert _same_amounts(served.loc[goods, 'InKind'], raw.hh_o17.mask(zero, 0)[goods])
    assert served.loc[cash, 'BothPeriods'].eq((annual.notna() & monthly.notna())[cash]).all()
    monthly_only = monthly.notna() & annual.isna()
    assert served.AmountPeriod.eq('Month').fillna(False).eq(monthly_only & cash).all()
    skipped = served.Routing.eq('skipped-after-no')
    assert served.loc[skipped, AMOUNTS + ['Received', 'Derivation']].isna().all().all()


def test_country_feature_sample_and_roster_alignment(tables):
    country, data = tables
    assert len(data) == 359309 and data.index.is_unique
    assert not data.index.to_frame(index=False).isna().any().any()
    household = data.index.droplevel(['asked', 'transfer_obs']).unique()
    sample = country.sample().reset_index().set_index(household.names)
    assert len(household) == len(sample) == 71954 and household.isin(sample.index).all()
    beneficiaries = data.loc[data.Recipient.notna()].reset_index().rename(columns={'Recipient': 'pid'})
    roster = country.household_roster().index
    assert len(beneficiaries) == 22156 and data.RecipientUnmatched.sum() == 3
    assert beneficiaries.set_index(roster.names).index.isin(roster).all()
    pooled = ll.Feature('private_transfers')(['Malawi'])
    assert set(pooled.index.get_level_values('currency')) == {'MWK'}
    pooled = pooled.droplevel(['country', 'currency']).reorder_levels(data.index.names)
    assert pooled.index.is_unique and len(pooled) == len(data) and data.index.isin(pooled.index).all()
    pooled = pooled.reindex(data.index)
    for name in AMOUNTS:
        assert _same_amounts(pooled[name], data[name])
    assert data.Derivation.value_counts().to_dict() == {
        KEY + 'gate-zero': 244267, KEY + 'gift-parts': 47681, KEY + 'child-cash': 15627}


def test_response_scope_and_ambiguous_inputs(tables):
    country, data = tables
    assert data.Routing.value_counts().to_dict() == {
        'answered': 320892, 'unanswered': 70, 'unrecognized': 4, 'skipped-after-no': 38343}
    assert data.ChildScreenConflict.sum() == 12
    assert data.LineFromOrder.sum() == 7744
    assert data.NonbankConflict.sum() == 1914
    conflict = data.loc[data.NonbankConflict.fillna(False)]
    assert (conflict.Received.eq(False) & conflict.Cash.isna()).sum() == 85
    assert conflict.Received.eq(True).sum() == 1829
    unknown = data.loc[data.Received.isna() & data[['Cash', 'InKind']].notna().any(axis=1)]
    assert len(unknown) == 5 and unknown.Response.eq('reported').all()
    assert set(unknown.index.get_level_values('t')) == {'2010-11'}
    invalid = unknown.loc[unknown.Routing.eq('unrecognized')]
    assert len(invalid) == 4
    assert invalid.Cash.gt(0).sum() == 1 and invalid.InKind.eq(0).sum() == 3
    assert unknown.loc[unknown.Routing.eq('unanswered'), 'InKind'].item() > 0
    assert data.OffPeriodRoute.sum() == 21
    assert data.PartialAmount.sum() == 276
    assert data.SplitStatus.value_counts().to_dict() == {
        'agrees': 6, 'differs': 1, 'partial': 244, 'absent': 4, 'no-total': 38873}
    cash = data.loc[data.ChildScreen.notna()].xs('cash', level='asked')
    assert len(cash) == 63832 and cash.BothPeriods.sum() == 701
    assert cash.Received.sum() == 16639 and cash.Cash.isna().sum() == 1130
    assert cash.AmountPeriod.eq('Month').sum() == 2170
    assert (cash.Received.eq(False) & cash.Cash.isna()).sum() == 85
    last = country.derivation_inputs(KEY + 'child-cash', wave='2024-25')
    assert len(last) == 17379 and last.Selected.sum() == 4480
    assert (last.hh_o13.gt(0) & last.hh_o14.eq(0)).sum() == 28
    for wave, selected, count in [('2004-05', 8557, 11280), ('2010-11', 5509, 36813)]:
        parts = country.derivation_inputs(KEY + 'gift-parts', wave=wave)
        assert len(parts) == count and parts.Selected.sum() == selected


@pytest.mark.parametrize('basis', ['FX', 'PPP-2017'])
def test_country_conversion_keeps_periods_and_missing_values(tables, basis):
    country, data = tables
    wave = '2016-17'
    before = data.xs(wave, level='t', drop_level=False)
    after = country.private_transfers(waves=[wave], numeraire=basis)
    assert len(after) == len(before) and set(after.index.get_level_values('currency')) == {basis}
    after = after.droplevel('currency').reindex(before.index)
    assert after.AmountPeriod.fillna('').eq(before.AmountPeriod.fillna('')).all()
    assert after.PartialAmount.eq(before.PartialAmount).all()
    for name in AMOUNTS:
        assert after[name].isna().equals(before[name].isna())
        positive = before[name].gt(0)
        assert positive.any()
        assert after.loc[positive, name].lt(before.loc[positive, name]).all()
        assert after.loc[before[name].eq(0), name].eq(0).all()
    # The components and their sum must still have the same currency.
    gift = after.index.get_level_values('transfer_obs').isin(['101', '102', '103'])
    parts = after.loc[gift, AMOUNTS[-3:]].sum(axis=1, min_count=1)
    total = after.loc[gift, ['Cash', 'Food', 'NonFood']].sum(axis=1, min_count=1)
    difference = (parts - total).abs().dropna()
    assert len(difference) == parts.count() and difference.max() < 1e-6
