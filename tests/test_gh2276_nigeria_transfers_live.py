"""Reconcile Nigerian transfer questions at the original grain, without printing IDs."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe, id_walk

pytestmark = pytest.mark.requires_s3
KEY = 'Nigeria::private_transfers::gate-zero'
OBS = ['t', 'i', 'asked', 'transfer_obs']

# Total, plain No, reported amount, blank, conflicting, Yes without amount.
COUNTS = {
    '2011Q1': (37648, 37211, 188, 232, 17, 0),
    '2013Q1': (54790, 38161, 169, 16454, 6, 0),
    '2016Q1': (51474, 37494, 343, 13108, 528, 1),
    '2019Q1': (76068, 73068, 3000, 0, 0, 0),
    '2023Q3': (119226, 86837, 5785, 26604, 0, 0),
}
# Each tuple gives the raw gate, first amount, second amount and currency.
SOURCES = {
    '2011Q1': ('Post Harvest Wave 1/Household/sect6_harvestw1', [
        ('s6q2', 's6q3', 's6q4', 's6q5'), ('s6q6', 's6q8', 's6q9', 's6q10')]),
    '2013Q1': ('Post Harvest Wave 2/Household/sect6_harvestw2', [
        ('s6q2', 's6q3', 's6q4a', 's6q4b'), ('s6q5', 's6q7', 's6q8a', 's6q8b')]),
    '2016Q1': ('sect6_harvestw3', [
        ('s6q2', 's6q4a', None, 's6q4b'), ('s6q5', 's6q8a', None, 's6q8b')]),
    '2019Q1': ('sect6_harvestw4', [
        ('s6q2', 's6q4a', None, 's6q4b'), ('s6q5', 's6q8a', None, 's6q8b'),
        ('s6q11', 's6q12', None, None), ('s6q15', 's6q17', None, None)]),
    '2023Q3': ('Post Planting Wave 5/Household/sect1e_plantingw5', [
        (f's1eq1__{j}', amount, None, None)
        for j, amount in enumerate(('s1eq3', 's1eq6', 's1eq8', 's1eq10'), 1)]),
}


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Nigeria')
    data = country.private_transfers()
    return lambda: (country, data)


def _source(country, t, name, columns):
    data = get_dataframe(country[t].file_path / 'Data' / (name + '.dta'),
                         columns=['hhid', *columns], missing_codes=False,
                         convert_categoricals=False)
    raw = data.assign(t=t, i=data.hhid.map(format_id)).set_index(['t', 'i'])
    return id_walk(raw, country.updated_ids, state='raw').reset_index()


def _same(a, b):
    return a.reset_index(drop=True).astype('Float64').equals(b.reset_index(drop=True).astype('Float64'))


@pytest.mark.parametrize('t', COUNTS)
def test_every_original_amount_gate_and_currency(served, t):
    country, data = served()
    wave = data.xs(t, level='t').reset_index()
    assert wave.AmountPeriod.eq('12 months').sum() == len(wave) and not wave.Repeated.any()
    responses = ['gate-no', 'reported', 'blank', 'contradicts-gate', 'gate-yes-blank']
    assert (len(wave), *(int(wave.Response.eq(label).sum()) for label in responses)) == COUNTS[t]
    name, questions = SOURCES[t]
    columns = ['indiv', *(x for q in questions for x in q if x)]
    early = len(questions) == 2
    if early:
        columns.append('s6q1')
    raw = _source(country, t, name, columns)
    raw['Recipient'] = raw.indiv.map(format_id)
    keys = ['i', 'Recipient']
    original = raw.set_index(keys).sort_index()
    for j, (gate, first, second, currency) in enumerate(questions):
        origin = 'abroad' if j < 2 else 'domestic'
        asked, local = ('cash', 'Cash') if j % 2 == 0 else ('in_kind', 'InKind')
        select = wave.Origin.eq(origin) & wave.asked.eq(asked) & wave.Recipient.notna()
        obs = wave.loc[select].set_index(keys).sort_index()
        same = obs.index.is_unique and obs.index.tolist() == original.index.tolist()
        assert same
        assert obs.Question.eq(name.split('/')[-1] + '.' + gate).sum() == len(original)
        assert _same(obs.Received.map({True: 1, False: 2}), original[gate])
        if early:
            assert _same(obs.OverallReceived.map({True: 1, False: 2}), original.s6q1)
        if currency:
            assert _same(obs.AmountCurrencyCode, original[currency])
        amount = original[first]
        if second:
            assert _same(obs.ForeignAmount, original[second])
        elif currency:
            naira = original[currency].eq(5 if t == '2016Q1' else 4)
            assert _same(obs.ForeignAmount, amount.where(~naira))
            amount = amount.where(naira)
        else:
            assert obs.ForeignAmount.isna().all()
        assert _same(obs[local].mask(obs.Derivation.notna()), amount)
        assert obs['InKind' if local == 'Cash' else 'Cash'].isna().all()


def test_early_conflicts_and_dual_currency(served):
    _, data = served()
    conflict = data.loc[data.Response.eq('contradicts-gate')]
    opposed = conflict.loc[conflict.Received.eq(False)]
    assert len(opposed) == 550 and opposed.OverallReceived.sum() == len(opposed)
    assert opposed[['Cash', 'InKind', 'ForeignAmount', 'Derivation']].isna().all().all()
    assert len(opposed.reset_index()[['t', 'i']].drop_duplicates()) == 64
    zeros = conflict.loc[conflict.Received.eq(True)]
    assert len(zeros) == 1 and zeros.Cash.eq(0).sum() == zeros.ForeignAmount.eq(0).sum() == 1
    for t, cash, goods in [('2011Q1', 65, 23), ('2013Q1', 38, 30)]:
        part = data.xs(t, level='t')
        assert (part.Cash.gt(0) & part.ForeignAmount.gt(0)).sum() == cash
        assert (part.InKind.gt(0) & part.ForeignAmount.gt(0)).sum() == goods
    assert (data.Received.isna() & data.InKind.gt(0)).sum() == 2
    for t, count in [('2016Q1', 21), ('2019Q1', 23)]:
        assert data.xs(t, level='t').ForeignAmount.gt(0).sum() == count


def test_channels_and_same_town_households(served):
    country, data = served()
    previous = data.xs('2019Q1', level='t').reset_index()
    many = previous.loc[previous.ChannelCodes.str.contains(',', na=False)]
    assert many.asked.value_counts().to_dict() == {'cash': 22, 'in_kind': 11}
    dom = previous.loc[previous.Origin.eq('domestic') & previous.asked.eq('cash')]
    assert dom.ChannelCodes.eq('5').sum() == 14
    last = data.xs('2023Q3', level='t').reset_index()
    assert last.Routing.eq('four-blank').sum() == 6634 * 4
    town = last.loc[last.transfer_obs.eq('same-town')]
    assert len(town) == 9542 and town.Recipient.isna().all()
    name = 'Post Planting Wave 5/Household/sect11_plantingw5'
    source = _source(country, '2023Q3', name, ['Sec13__id', 's13q1', 's13q2'])
    for code, asked, column, blank in [(105, 'cash', 'Cash', 31), (106, 'in_kind', 'InKind', 37)]:
        obs = town.loc[town.asked.eq(asked)].set_index('i').sort_index()
        raw = source.loc[source.Sec13__id.eq(code)].set_index('i').sort_index()
        same = raw.index.is_unique and obs.index.tolist() == raw.index.tolist()
        assert same
        assert _same(obs.Received.map({True: 1, False: 2}), raw.s13q1)
        assert _same(obs[column].mask(obs.Derivation.notna()), raw.s13q2)
        assert obs.Received.isna().sum() == blank
    assert last.loc[last.Received.eq(True), 'i'].nunique() == 2209
    assert town.loc[town.Received.eq(True), 'i'].nunique() == 610
    assert last.loc[last.Received.eq(True) & last.Recipient.notna(), 'i'].nunique() == 2031


def test_raw_answers_replay_every_derived_zero(served):
    country, data = served()
    inputs = country.derivation_inputs(KEY)
    marked = data.loc[data.Derivation.notna()].reset_index().set_index(OBS)
    assert len(marked) == len(inputs) == 272771
    assert inputs.index.is_unique and inputs.index.isin(marked.index).all()
    assert marked.Derivation.eq(KEY).sum() == marked.Response.eq('gate-no').sum() == len(inputs)
    for asked, column in [('cash', 'Cash'), ('in_kind', 'InKind')]:
        part = marked.xs(asked, level='asked')
        assert part[column].eq(0).sum() == len(part)
    ordered = inputs.reindex(marked.index)
    for name, group in marked.groupby('Question', observed=True):
        q = name.split('.')[-1].split('[')[0]
        source = ordered.loc[group.index]
        plain = source[q].eq(2) | source.s6q1.eq(2)
        assert plain.sum() == len(source)
    one = country.derivation_inputs(KEY, wave='2015-16')
    assert len(one) == 37494 and one.index.isin(inputs.index).all()
    assert one.equals(country.derivation_inputs(KEY, wave='2016Q1'))


def test_public_index_and_payment_scope(served):
    country, data = served()
    assert len(data) == 339206 and data.index.is_unique
    assert country.private_transfers(waves=['2018Q3']).empty
    one = country.private_transfers(waves=['2019Q1'], currency='column')
    assert len(one) == 76068 and one.currency.eq('NGN').sum() == len(one)
    same = ll.Country('Nigeria').private_transfers().equals(data)
    assert same
    feature = ll.Feature('private_transfers')(['Nigeria'])
    assert set(feature.index.get_level_values('currency')) == {'NGN'}
    for frame, count in [(one, 73068), (data, 272771), (feature, 272771)]:
        assert frame.attrs['derivations']['Nigeria'][KEY]['rows'] == count
    a = data.reset_index().set_index(OBS).sort_index()
    b = feature.reset_index().set_index(OBS).sort_index()
    same = a.index.tolist() == b.index.tolist()
    assert same
    for field in a:
        same = (a[field].eq(b[field]) | (a[field].isna() & b[field].isna())).fillna(False).all()
        assert same, field
